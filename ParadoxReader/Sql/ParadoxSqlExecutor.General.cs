using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;

namespace ParadoxReader.Sql
{
    /// <summary>
    /// General SELECT engine: handles everything the streaming projection
    /// readers can't - computed expressions, scalar functions, aggregates
    /// (including expressions and DISTINCT inside them), GROUP BY, HAVING,
    /// SELECT DISTINCT, ORDER BY, and WHERE conditions that need calculations
    /// or column-to-column comparisons. Results are materialized into a
    /// DataTable and returned as its reader.
    /// </summary>
    internal sealed partial class ParadoxSqlExecutor
    {
        private readonly SqlTableCache tableCache = new SqlTableCache();

        /// <summary>
        /// Upper bound (estimated bytes) on whole-table in-memory caching used
        /// to accelerate repeated JOIN/aggregate queries; 0 disables caching.
        /// </summary>
        public long TableCacheBudgetBytes
        {
            get => tableCache.BudgetBytes;
            set => tableCache.BudgetBytes = value;
        }

        /// <summary>
        /// Full-table read for SELECT processing: served from the in-memory
        /// cache when the table fits the budget, otherwise streamed.
        /// </summary>
        private IEnumerable<ParadoxRecord> ScanTable(ParadoxTableFile table) =>
            (IEnumerable<ParadoxRecord>)tableCache.TryGet(table) ?? table.Enumerate();

        private IDataReader ExecuteGeneralSelect(SelectStatement stmt, IDictionary<string, object> parameters)
        {
            var tables = new List<ParadoxFile>();
            var aliasToTableIndex = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            var rows = BuildJoinedRows(stmt, parameters, tables, aliasToTableIndex);

            var ctx = new EvalContext(tables, aliasToTableIndex, parameters);

            if (stmt.WhereGeneral != null)
            {
                if (ctx.ContainsAggregate(stmt.WhereGeneral))
                    throw new SqlExecutionException("Aggregate functions are not allowed in WHERE; use HAVING.");
                ctx.Bind(stmt.WhereGeneral);
                var where = stmt.WhereGeneral;
                rows = rows.Where(r => SqlEval.ToBool(ctx.Eval(where, r, null)) == true);
            }

            // Expand stars into bound columns and resolve output names.
            var items = ExpandSelectItems(stmt, tables, aliasToTableIndex);
            var aliasMap = new Dictionary<string, SqlExpr>(StringComparer.OrdinalIgnoreCase);
            foreach (var it in items)
                if (it.Alias != null && !aliasMap.ContainsKey(it.Alias))
                    aliasMap[it.Alias] = it.Expr;

            // ORDER BY: output ordinal (ORDER BY 2) or select alias, else expression.
            var orderExprs = new List<(SqlExpr expr, bool desc)>();
            if (stmt.OrderBy != null)
            {
                foreach (var ob in stmt.OrderBy)
                {
                    SqlExpr e = ob.Expr;
                    if (e is LiteralExpr lit && lit.Value.ValueKind == SqlValue.Kind.Number)
                    {
                        int ordinal = (int)lit.Value.NumberValue;
                        if (ordinal < 1 || ordinal > items.Count || ordinal != lit.Value.NumberValue)
                            throw new SqlExecutionException($"ORDER BY position {lit.Value.NumberValue} is out of range (1..{items.Count}).");
                        e = items[ordinal - 1].Expr;
                    }
                    else
                    {
                        e = SubstituteAliases(e, aliasMap, ctx);
                    }
                    orderExprs.Add((e, ob.Descending));
                }
            }

            var having = stmt.Having == null ? null : SubstituteAliases(stmt.Having, aliasMap, ctx);
            var groupBy = stmt.GroupBy?.Select(g => SubstituteAliases(g, aliasMap, ctx)).ToList();

            foreach (var it in items) ctx.Bind(it.Expr);
            foreach (var o in orderExprs) ctx.Bind(o.expr);
            if (having != null) ctx.Bind(having);
            if (groupBy != null) foreach (var g in groupBy) ctx.Bind(g);

            bool aggregateMode = groupBy != null || having != null ||
                                 items.Any(i => ctx.ContainsAggregate(i.Expr)) ||
                                 orderExprs.Any(o => ctx.ContainsAggregate(o.expr));

            var outputRows = new List<(object[] values, object[] sortKeys)>();

            if (aggregateMode)
            {
                groupBy = groupBy ?? new List<SqlExpr>();
                foreach (var g in groupBy)
                    if (ctx.ContainsAggregate(g))
                        throw new SqlExecutionException($"Aggregate functions are not allowed in GROUP BY ('{g}').");

                var groupCanon = new HashSet<string>(groupBy.Select(ctx.Canon));
                foreach (var it in items) ctx.ValidateGrouped(it.Expr, groupCanon, "SELECT");
                foreach (var o in orderExprs) ctx.ValidateGrouped(o.expr, groupCanon, "ORDER BY");
                if (having != null) ctx.ValidateGrouped(having, groupCanon, "HAVING");

                var groups = new List<List<ParadoxRecord[]>>();
                var lookup = new Dictionary<SqlValueKey, List<ParadoxRecord[]>>();
                foreach (var row in rows)
                {
                    var keyValues = new object[groupBy.Count];
                    for (int i = 0; i < keyValues.Length; i++)
                        keyValues[i] = GroupNormalize(ctx.Eval(groupBy[i], row, null));
                    var key = SqlValueKey.ForJoin(keyValues);
                    if (!lookup.TryGetValue(key, out var list))
                    {
                        list = new List<ParadoxRecord[]>();
                        lookup[key] = list;
                        groups.Add(list);
                    }
                    list.Add(row);
                }
                if (groupBy.Count == 0 && groups.Count == 0)
                    groups.Add(new List<ParadoxRecord[]>()); // aggregate over an empty set still yields one row

                foreach (var g in groups)
                {
                    var rep = g.Count > 0 ? g[0] : null;
                    if (having != null && SqlEval.ToBool(ctx.Eval(having, rep, g)) != true)
                        continue;
                    var values = items.Select(it => ctx.Eval(it.Expr, rep, g)).ToArray();
                    var sortKeys = orderExprs.Select(o => ctx.Eval(o.expr, rep, g)).ToArray();
                    outputRows.Add((values, sortKeys));
                }
            }
            else
            {
                foreach (var row in rows)
                {
                    var values = items.Select(it => ctx.Eval(it.Expr, row, null)).ToArray();
                    var sortKeys = orderExprs.Select(o => ctx.Eval(o.expr, row, null)).ToArray();
                    outputRows.Add((values, sortKeys));
                }
            }

            if (stmt.Distinct)
            {
                var seen = new HashSet<SqlValueKey>();
                outputRows = outputRows.Where(r => seen.Add(SqlValueKey.Of(r.values.Select(GroupNormalize).ToArray()))).ToList();
            }

            if (orderExprs.Count > 0)
            {
                // Stable sort (List.Sort isn't): order by keys, then original position.
                var indexed = outputRows.Select((r, i) => (r, i)).ToList();
                indexed.Sort((a, b) =>
                {
                    for (int k = 0; k < orderExprs.Count; k++)
                    {
                        int c = SqlEval.CompareForSort(a.r.sortKeys[k], b.r.sortKeys[k]);
                        if (c != 0) return orderExprs[k].desc ? -c : c;
                    }
                    return a.i.CompareTo(b.i);
                });
                outputRows = indexed.Select(x => x.r).ToList();
            }

            return BuildResultTable(items, outputRows.Select(r => r.values).ToList(), ctx).CreateDataReader();
        }

        /// <summary>Trailing blanks are insignificant for grouping/DISTINCT on Paradox alpha fields.</summary>
        private static object GroupNormalize(object v) => v is string s ? s.TrimEnd() : v;

        private sealed class OutputItem
        {
            public SqlExpr Expr;
            public string Alias;
            public string Name;
        }

        private static List<OutputItem> ExpandSelectItems(SelectStatement stmt, List<ParadoxFile> tables,
            Dictionary<string, int> aliasToTableIndex)
        {
            var result = new List<OutputItem>();

            void AddTable(int t)
            {
                for (int f = 0; f < tables[t].FieldTypes.Length; f++)
                {
                    string name = tables[t].FieldNames[f];
                    result.Add(new OutputItem
                    {
                        Expr = new BoundColumnExpr { TableIndex = t, FieldIndex = f, Name = name },
                        Name = name,
                    });
                }
            }

            if (stmt.IsSelectStar)
            {
                for (int t = 0; t < tables.Count; t++) AddTable(t);
                return result;
            }

            foreach (var item in stmt.Items)
            {
                if (item.IsStar)
                {
                    if (item.StarTableAlias == null)
                    {
                        for (int t = 0; t < tables.Count; t++) AddTable(t);
                    }
                    else
                    {
                        if (!aliasToTableIndex.TryGetValue(item.StarTableAlias, out int t))
                            throw new SqlExecutionException($"Unknown table alias '{item.StarTableAlias}'.");
                        AddTable(t);
                    }
                    continue;
                }

                string name = item.Alias;
                if (name == null)
                    name = item.Expr is ColumnExpr ce ? ce.Column.ColumnName : item.Expr.ToString();
                result.Add(new OutputItem { Expr = item.Expr, Alias = item.Alias, Name = name });
            }
            return result;
        }

        /// <summary>
        /// Replaces unqualified column references that match a SELECT alias
        /// (and are not a real column) with the aliased expression.
        /// </summary>
        private static SqlExpr SubstituteAliases(SqlExpr e, Dictionary<string, SqlExpr> aliasMap, EvalContext ctx)
        {
            if (aliasMap.Count == 0) return e;
            switch (e)
            {
                case ColumnExpr c when c.Column.TableAlias == null && aliasMap.TryGetValue(c.Column.ColumnName, out var target):
                    // A real column of the same name wins (standard SQL); otherwise use the alias.
                    bool isColumn;
                    try { isColumn = ctx.TryResolve(c.Column, out _); }
                    catch (SqlExecutionException) { isColumn = false; } // ambiguous column name: prefer the alias
                    return isColumn ? e : target;
                case BinaryExpr b:
                    return new BinaryExpr { Op = b.Op, Left = SubstituteAliases(b.Left, aliasMap, ctx), Right = SubstituteAliases(b.Right, aliasMap, ctx) };
                case UnaryExpr u:
                    return new UnaryExpr { Op = u.Op, Operand = SubstituteAliases(u.Operand, aliasMap, ctx) };
                case IsNullExpr n:
                    return new IsNullExpr { Operand = SubstituteAliases(n.Operand, aliasMap, ctx), Negated = n.Negated };
                case FunctionExpr f when !f.IsAggregate:
                    return new FunctionExpr { Name = f.Name, IsStar = f.IsStar, Distinct = f.Distinct, Args = f.Args.Select(a => SubstituteAliases(a, aliasMap, ctx)).ToList() };
                default:
                    return e;
            }
        }

        private static DataTable BuildResultTable(List<OutputItem> items, List<object[]> rows, EvalContext ctx)
        {
            var table = new DataTable("Result");
            var used = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            for (int i = 0; i < items.Count; i++)
            {
                string name = items[i].Name;
                string unique = name;
                for (int n = 1; !used.Add(unique); n++) unique = $"{name}_{n}";

                Type declared = ctx.DeclaredType(items[i].Expr);
                int col = i;
                Type type = declared ?? SqlEval.InferColumnType(rows.Select(r => r[col]), typeof(string));
                if (declared != null && rows.Any(r => r[col] != null && r[col].GetType() != declared))
                    type = SqlEval.InferColumnType(rows.Select(r => r[col]), declared);
                table.Columns.Add(unique, type);
            }

            table.BeginLoadData();
            foreach (var r in rows)
            {
                var values = new object[r.Length];
                for (int i = 0; i < r.Length; i++)
                {
                    var v = r[i];
                    var colType = table.Columns[i].DataType;
                    if (v == null) values[i] = DBNull.Value;
                    else if (colType == typeof(object) || colType == v.GetType()) values[i] = v;
                    else values[i] = Convert.ChangeType(v, colType, System.Globalization.CultureInfo.InvariantCulture);
                }
                table.LoadDataRow(values, true);
            }
            table.EndLoadData();
            return table;
        }

        // ----------------------------------------------------------------
        // Expression evaluation
        // ----------------------------------------------------------------

        private sealed class EvalContext
        {
            private readonly List<ParadoxFile> tables;
            private readonly Dictionary<string, int> aliasToTableIndex;
            private readonly IDictionary<string, object> parameters;
            private readonly Dictionary<ColumnExpr, (int t, int f)> resolved = new Dictionary<ColumnExpr, (int, int)>();

            public EvalContext(List<ParadoxFile> tables, Dictionary<string, int> aliasToTableIndex, IDictionary<string, object> parameters)
            {
                this.tables = tables;
                this.aliasToTableIndex = aliasToTableIndex;
                this.parameters = parameters;
            }

            public bool TryResolve(SqlColumnRef col, out (int t, int f) pos)
            {
                pos = default;
                int t;
                if (col.TableAlias == null)
                {
                    // Unqualified: must be unique across the joined tables.
                    int found = -1, fieldIdx = -1;
                    for (int i = 0; i < tables.Count; i++)
                    {
                        int f = Array.FindIndex(tables[i].FieldNames, n => string.Equals(n, col.ColumnName, StringComparison.OrdinalIgnoreCase));
                        if (f < 0) continue;
                        if (found >= 0)
                            throw new SqlExecutionException($"Column '{col.ColumnName}' is ambiguous; qualify it with a table alias.");
                        found = i;
                        fieldIdx = f;
                    }
                    if (found < 0) return false;
                    pos = (found, fieldIdx);
                    return true;
                }
                if (!aliasToTableIndex.TryGetValue(col.TableAlias, out t))
                    throw new SqlExecutionException($"Unknown table alias '{col.TableAlias}'.");
                int fi = Array.FindIndex(tables[t].FieldNames, n => string.Equals(n, col.ColumnName, StringComparison.OrdinalIgnoreCase));
                if (fi < 0) return false;
                pos = (t, fi);
                return true;
            }

            /// <summary>Resolves every column
            public void Bind(SqlExpr e)
            {
                switch (e)
                {
                    case ColumnExpr c:
                        if (c.Column.IsStar)
                            throw new SqlExecutionException($"'{c.Column}' is not valid in an expression.");
                        if (!resolved.ContainsKey(c))
                        {
                            if (!TryResolve(c.Column, out var pos))
                                throw new SqlExecutionException($"Unknown column '{c.Column}'.");
                            resolved[c] = pos;
                        }
                        break;
                    case BinaryExpr b: Bind(b.Left); Bind(b.Right); break;
                    case UnaryExpr u: Bind(u.Operand); break;
                    case IsNullExpr n: Bind(n.Operand); break;
                    case FunctionExpr f:
                        if (!f.IsAggregate && !SqlEval.ScalarFunctions.Contains(f.Name))
                            throw new SqlExecutionException($"Unknown function '{f.Name}'.");
                        foreach (var a in f.Args)
                        {
                            if (f.IsAggregate && ContainsAggregate(a))
                                throw new SqlExecutionException($"Aggregate functions cannot be nested ('{f}').");
                            Bind(a);
                        }
                        break;
                }
            }

            public bool ContainsAggregate(SqlExpr e)
            {
                switch (e)
                {
                    case FunctionExpr f: return f.IsAggregate || f.Args.Any(ContainsAggregate);
                    case BinaryExpr b: return ContainsAggregate(b.Left) || ContainsAggregate(b.Right);
                    case UnaryExpr u: return ContainsAggregate(u.Operand);
                    case IsNullExpr n: return ContainsAggregate(n.Operand);
                    default: return false;
                }
            }

            /// <summary>Canonical text of an expression with columns resolved to positions, for GROUP BY matching.</summary>
            public string Canon(SqlExpr e)
            {
                switch (e)
                {
                    case ColumnExpr c: return resolved.TryGetValue(c, out var p) ? $"#{p.t}.{p.f}" : c.ToString();
                    case BoundColumnExpr bc: return $"#{bc.TableIndex}.{bc.FieldIndex}";
                    case LiteralExpr l: return l.ToString();
                    case BinaryExpr b: return $"({Canon(b.Left)} {b.Op} {Canon(b.Right)})";
                    case UnaryExpr u: return $"({u.Op} {Canon(u.Operand)})";
                    case IsNullExpr n: return $"({Canon(n.Operand)} IS {(n.Negated ? "NOT " : "")}NULL)";
                    case FunctionExpr f: return f.IsStar ? f.Name + "(*)" : $"{f.Name}({(f.Distinct ? "DISTINCT " : "")}{string.Join(",", f.Args.Select(Canon))})";
                    default: return e.ToString();
                }
            }

            /// <summary>
            /// In a grouped query, every column reference outside an aggregate
            /// must be (part of) a GROUP BY expression.
            /// </summary>
            public void ValidateGrouped(SqlExpr e, HashSet<string> groupCanon, string clause)
            {
                if (groupCanon.Contains(Canon(e))) return;
                switch (e)
                {
                    case ColumnExpr _:
                    case BoundColumnExpr _:
                        throw new SqlExecutionException(
                            $"{clause} column '{e}' must appear in the GROUP BY clause or be used in an aggregate function.");
                    case BinaryExpr b: ValidateGrouped(b.Left, groupCanon, clause); ValidateGrouped(b.Right, groupCanon, clause); break;
                    case UnaryExpr u: ValidateGrouped(u.Operand, groupCanon, clause); break;
                    case IsNullExpr n: ValidateGrouped(n.Operand, groupCanon, clause); break;
                    case FunctionExpr f when !f.IsAggregate:
                        foreach (var a in f.Args) ValidateGrouped(a, groupCanon, clause);
                        break;
                }
            }

            /// <summary>Declared CLR type for direct column references and COUNT; null when it must be inferred.</summary>
            public Type DeclaredType(SqlExpr e)
            {
                switch (e)
                {
                    case ColumnExpr c when resolved.TryGetValue(c, out var p):
                        return SqlFieldTypeMapper.GetFieldType(tables[p.t].FieldTypes[p.f]);
                    case BoundColumnExpr bc:
                        return SqlFieldTypeMapper.GetFieldType(tables[bc.TableIndex].FieldTypes[bc.FieldIndex]);
                    case FunctionExpr f when f.Name == "COUNT":
                        return typeof(int);
                    case FunctionExpr f when (f.Name == "MIN" || f.Name == "MAX") && f.Args.Count == 1:
                        return DeclaredType(f.Args[0]);
                    default:
                        return null;
                }
            }

            /// <summary>
            /// Evaluates an expression for one joined row, or - when
            /// <paramref name="group"/> is non-null - for a group, where
            /// aggregates range over the group's rows and other column
            /// references read the representative row.
            /// </summary>
            public object Eval(SqlExpr e, ParadoxRecord[] row, List<ParadoxRecord[]> group)
            {
                switch (e)
                {
                    case ColumnExpr c:
                    {
                        if (row == null) return null;
                        var p = resolved[c];
                        return row[p.t]?.DataValues[p.f];
                    }
                    case BoundColumnExpr bc:
                        return row?[bc.TableIndex]?.DataValues[bc.FieldIndex];

                    case LiteralExpr l:
                        return LiteralValue(l.Value);

                    case BinaryExpr b:
                        if (b.Op == "AND")
                        {
                            var l = SqlEval.ToBool(Eval(b.Left, row, group));
                            if (l == false) return false;
                            var r = SqlEval.ToBool(Eval(b.Right, row, group));
                            if (r == false) return false;
                            return l == true && r == true ? (object)true : null;
                        }
                        if (b.Op == "OR")
                        {
                            var l = SqlEval.ToBool(Eval(b.Left, row, group));
                            if (l == true) return true;
                            var r = SqlEval.ToBool(Eval(b.Right, row, group));
                            if (r == true) return true;
                            return l == false && r == false ? (object)false : null;
                        }
                        return SqlEval.Binary(b.Op, Eval(b.Left, row, group), Eval(b.Right, row, group));

                    case UnaryExpr u:
                        if (u.Op == "NOT")
                        {
                            var v = SqlEval.ToBool(Eval(u.Operand, row, group));
                            return v.HasValue ? (object)!v.Value : null;
                        }
                        return SqlEval.Negate(Eval(u.Operand, row, group));

                    case IsNullExpr n:
                    {
                        bool isNull = Eval(n.Operand, row, group) == null;
                        return n.Negated ? !isNull : isNull;
                    }

                    case FunctionExpr f when f.IsAggregate:
                        if (group == null)
                            throw new SqlExecutionException($"Aggregate '{f}' is not valid here.");
                        return Aggregate(f, group);

                    case FunctionExpr f:
                        return SqlEval.CallScalar(f.Name, f.Args.Select(a => Eval(a, row, group)).ToArray());

                    default:
                        throw new SqlExecutionException($"Unsupported expression '{e}'.");
                }
            }

            private object LiteralValue(SqlValue v)
            {
                switch (v.ValueKind)
                {
                    case SqlValue.Kind.String: return v.StringValue;
                    case SqlValue.Kind.Number:
                        return v.NumberValue == Math.Floor(v.NumberValue) && Math.Abs(v.NumberValue) < long.MaxValue
                            ? (object)(long)v.NumberValue
                            : v.NumberValue;
                    case SqlValue.Kind.Bool: return v.BoolValue;
                    case SqlValue.Kind.Null: return null;
                    default:
                        if (parameters == null || !parameters.TryGetValue(v.ParameterName, out var pv))
                            throw new SqlExecutionException($"No value supplied for parameter '@{v.ParameterName}'.");
                        return pv is DBNull ? null : pv;
                }
            }

            private object Aggregate(FunctionExpr f, List<ParadoxRecord[]> group)
            {
                if (f.IsStar) return group.Count;

                var arg = f.Args[0];
                IEnumerable<object> values = group.Select(r => Eval(arg, r, null)).Where(v => v != null);
                if (f.Distinct)
                {
                    var seen = new HashSet<SqlValueKey>();
                    values = values.Where(v => seen.Add(SqlValueKey.Of(GroupNormalize(v))));
                }
                var list = values.ToList();

                switch (f.Name)
                {
                    case "COUNT": return list.Count;
                    case "MIN": return list.Count == 0 ? null : list.Aggregate((a, b) => SqlEval.Compare(a, b) <= 0 ? a : b);
                    case "MAX": return list.Count == 0 ? null : list.Aggregate((a, b) => SqlEval.Compare(a, b) >= 0 ? a : b);
                    case "SUM":
                    {
                        if (list.Count == 0) return null;
                        if (list.All(v => v is TimeSpan))
                            return list.Aggregate(TimeSpan.Zero, (total, v) => total + (TimeSpan)v);
                        object acc = null;
                        foreach (var v in list)
                            acc = acc == null ? (SqlEval.IsNumeric(v) ? v : SqlEval.ToDouble(v)) : SqlEval.Binary("+", acc, SqlEval.IsNumeric(v) ? v : SqlEval.ToDouble(v));
                        return acc is short || acc is int ? Convert.ToInt64(acc) : acc;
                    }
                    case "AVG":
                    {
                        if (list.Count == 0) return null;
                        if (list.All(v => v is decimal))
                            return list.Average(v => (decimal)v);
                        if (list.All(v => v is TimeSpan))
                            return TimeSpan.FromTicks((long)list.Average(v => ((TimeSpan)v).Ticks));
                        return list.Average(v => SqlEval.ToDouble(v));
                    }
                    default:
                        throw new SqlExecutionException($"Unsupported aggregate function '{f.Name}'.");
                }
            }
        }
    }
}
