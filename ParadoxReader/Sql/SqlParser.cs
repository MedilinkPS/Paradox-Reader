using System;
using System.Collections.Generic;
using System.Globalization;

namespace ParadoxReader.Sql
{
    /// <summary>
    /// Recursive-descent parser for a constrained BDE Local SQL-like subset:
    /// SELECT (with optional INNER/LEFT [OUTER] JOINs using equality ON
    /// conditions) plus single-table INSERT/UPDATE/DELETE, all with a WHERE
    /// clause built from =,&lt;&gt;,&lt;,&lt;=,&gt;,&gt;= comparisons combined
    /// with AND/OR and parentheses. No subqueries, aggregates, GROUP BY, or
    /// ORDER BY are supported (see ParadoxSqlExecutor remarks).
    ///
    /// Grammar (informal EBNF):
    ///   statement    := selectStmt | insertStmt | updateStmt | deleteStmt
    ///   selectStmt   := 'SELECT' ('*' | qualColumnList) 'FROM' tableRef joinClause* ('WHERE' whereExpr)?
    ///   joinClause   := ('INNER' | 'LEFT' 'OUTER'?)? 'JOIN' tableRef 'ON' joinEquality ('AND' joinEquality)*
    ///   joinEquality := qualColumnRef '=' qualColumnRef
    ///   insertStmt   := 'INSERT' 'INTO' tableRef ('(' columnList ')')? 'VALUES' '(' valueList ')'
    ///   updateStmt   := 'UPDATE' tableRef ('AS'? alias)? 'SET' assignment (',' assignment)* ('WHERE' whereExpr)?
    ///   deleteStmt   := 'DELETE' 'FROM' tableRef ('WHERE' whereExpr)?
    ///   tableRef     := (quotedLiteral | identifier) ('AS'? identifier)?
    ///   columnList   := columnRef (',' columnRef)*
    ///   columnRef    := (identifier '.')? (identifier | quotedLiteral)
    ///   qualColumnList := qualColumnRef (',' qualColumnRef)*
    ///   qualColumnRef := (identifier '.')? (identifier | quotedLiteral | '*')
    ///   assignment   := columnRef '=' value
    ///   whereExpr    := orExpr
    ///   orExpr       := andExpr ('OR' andExpr)*
    ///   andExpr      := comparison ('AND' comparison)*
    ///   comparison   := '(' whereExpr ')' | qualColumnRef operator value
    ///   value        := quotedLiteral | number | 'TRUE' | 'FALSE' | 'NULL'
    /// </summary>
    internal sealed class SqlParser
    {
        private readonly List<SqlToken> tokens;
        private int pos;
        private int positionalParameterCount; // sequential index used to synthesize names for '?' placeholders

        public SqlParser(string sql)
        {
            tokens = new SqlTokenizer(sql).Tokenize();
            pos = 0;
        }

        private SqlToken Current => tokens[pos];

        private bool IsKeyword(string kw) =>
            Current.Type == SqlTokenType.Keyword && string.Equals(Current.Text, kw, StringComparison.OrdinalIgnoreCase);

        private SqlToken Expect(SqlTokenType type, string what)
        {
            if (Current.Type != type)
                throw new SqlParseException($"Expected {what} at position {Current.Position}, found '{Current.Text}' ({Current.Type})");
            var t = Current;
            pos++;
            return t;
        }

        private SqlToken ExpectKeyword(string kw)
        {
            if (!IsKeyword(kw))
                throw new SqlParseException($"Expected keyword '{kw}' at position {Current.Position}, found '{Current.Text}'");
            var t = Current;
            pos++;
            return t;
        }

        public SqlStatement Parse()
        {
            SqlStatement stmt;
            if (IsKeyword("SELECT")) stmt = ParseSelect();
            else if (IsKeyword("INSERT")) stmt = ParseInsert();
            else if (IsKeyword("UPDATE")) stmt = ParseUpdate();
            else if (IsKeyword("DELETE")) stmt = ParseDelete();
            else throw new SqlParseException($"Expected SELECT/INSERT/UPDATE/DELETE at position {Current.Position}, found '{Current.Text}'");

            // Allow an optional trailing semicolon.
            if (Current.Type == SqlTokenType.Semicolon) pos++;

            if (Current.Type != SqlTokenType.EndOfInput)
                throw new SqlParseException($"Unexpected trailing input at position {Current.Position}: '{Current.Text}'");

            return stmt;
        }

        // ----------------------------------------------------------------
        // SELECT
        // ----------------------------------------------------------------

        private SelectStatement ParseSelect()
        {
            ExpectKeyword("SELECT");

            var stmt = new SelectStatement();
            if (IsKeyword("DISTINCT"))
            {
                pos++;
                stmt.Distinct = true;
            }

            if (Current.Type == SqlTokenType.Star)
            {
                pos++;
                stmt.IsSelectStar = true;
            }
            else
            {
                stmt.Items = ParseSelectList();
                stmt.Columns = TryGetPlainColumns(stmt.Items);
            }

            ExpectKeyword("FROM");
            stmt.Table = ParseTableRef();

            stmt.Joins = new List<JoinClause>();
            while (IsKeyword("JOIN") || IsKeyword("INNER") || IsKeyword("LEFT"))
            {
                stmt.Joins.Add(ParseJoinClause());
            }
            if (stmt.Joins.Count == 0) stmt.Joins = null;

            if (IsKeyword("WHERE"))
            {
                pos++;
                var whereExpr = ParseExpr();
                stmt.Where = TryConvertToWhereExpr(whereExpr);
                if (stmt.Where == null)
                    stmt.WhereGeneral = whereExpr;
            }

            if (IsKeyword("GROUP"))
            {
                pos++;
                ExpectKeyword("BY");
                stmt.GroupBy = new List<SqlExpr> { ParseExpr() };
                while (Current.Type == SqlTokenType.Comma)
                {
                    pos++;
                    stmt.GroupBy.Add(ParseExpr());
                }
            }

            if (IsKeyword("HAVING"))
            {
                pos++;
                stmt.Having = ParseExpr();
            }

            if (IsKeyword("ORDER"))
            {
                pos++;
                ExpectKeyword("BY");
                stmt.OrderBy = new List<OrderByItem> { ParseOrderByItem() };
                while (Current.Type == SqlTokenType.Comma)
                {
                    pos++;
                    stmt.OrderBy.Add(ParseOrderByItem());
                }
            }

            return stmt;
        }

        /// <summary>
        /// Returns the SELECT list as plain column references when it contains
        /// only un-aliased columns/stars and no expressions or aggregates, so the
        /// streaming readers can serve it; otherwise null.
        /// </summary>
        private static List<SqlColumnRef> TryGetPlainColumns(List<SelectItem> items)
        {
            var cols = new List<SqlColumnRef>();
            foreach (var item in items)
            {
                if (item.Alias != null) return null;
                if (item.IsStar)
                    cols.Add(new SqlColumnRef { TableAlias = item.StarTableAlias, ColumnName = "*" });
                else if (item.Expr is ColumnExpr ce)
                    cols.Add(ce.Column);
                else
                    return null;
            }
            return cols;
        }

        private List<SelectItem> ParseSelectList()
        {
            var list = new List<SelectItem> { ParseSelectItem() };
            while (Current.Type == SqlTokenType.Comma)
            {
                pos++;
                list.Add(ParseSelectItem());
            }
            return list;
        }

        private SelectItem ParseSelectItem()
        {
            // alias.*
            if ((Current.Type == SqlTokenType.Identifier || Current.Type == SqlTokenType.QuotedIdentifier) &&
                Peek(1).Type == SqlTokenType.Dot && Peek(2).Type == SqlTokenType.Star)
            {
                var alias = Current.Text;
                pos += 3;
                return new SelectItem { IsStar = true, StarTableAlias = alias };
            }

            var item = new SelectItem { Expr = ParseExpr() };

            if (IsKeyword("AS"))
            {
                pos++;
                if (Current.Type != SqlTokenType.Identifier && Current.Type != SqlTokenType.QuotedIdentifier)
                    throw new SqlParseException($"Expected alias at position {Current.Position}, found '{Current.Text}'");
                item.Alias = Current.Text;
                pos++;
            }
            else if (Current.Type == SqlTokenType.Identifier || Current.Type == SqlTokenType.QuotedIdentifier)
            {
                item.Alias = Current.Text;
                pos++;
            }
            return item;
        }

        private OrderByItem ParseOrderByItem()
        {
            var item = new OrderByItem { Expr = ParseExpr() };
            if (IsKeyword("DESC")) { pos++; item.Descending = true; }
            else if (IsKeyword("ASC")) pos++;
            return item;
        }

        private SqlToken Peek(int ahead) =>
            pos + ahead < tokens.Count ? tokens[pos + ahead] : tokens[tokens.Count - 1];

        // ----------------------------------------------------------------
        // General expressions (SELECT list, GROUP BY, HAVING, ORDER BY)
        //
        //   expr       := orExpr
        //   orExpr     := andExpr ('OR' andExpr)*
        //   andExpr    := notExpr ('AND' notExpr)*
        //   notExpr    := 'NOT' notExpr | compare
        //   compare    := additive ((op additive) | 'IS' 'NOT'? 'NULL')?
        //   additive   := multiply (('+' | '-' | '||') multiply)*
        //   multiply   := unary (('*' | '/' | '%') unary)*
        //   unary      := '-' unary | primary
        //   primary    := number | parameter | NULL | TRUE | FALSE | '(' expr ')'
        //               | name '(' ('*' | 'DISTINCT'? expr (',' expr)*)? ')'
        //               | qualColumnRef
        //
        // Single-quoted text is a column name (BDE convention) except on the
        // right-hand side of a comparison, where it is a string literal.
        // ----------------------------------------------------------------

        private bool quotedIsLiteral;

        private SqlExpr ParseExpr() => ParseOrExpr();

        private SqlExpr ParseOrExpr()
        {
            var left = ParseAndExpr();
            while (IsKeyword("OR"))
            {
                pos++;
                left = new BinaryExpr { Op = "OR", Left = left, Right = ParseAndExpr() };
            }
            return left;
        }

        private SqlExpr ParseAndExpr()
        {
            var left = ParseNotExpr();
            while (IsKeyword("AND"))
            {
                pos++;
                left = new BinaryExpr { Op = "AND", Left = left, Right = ParseNotExpr() };
            }
            return left;
        }

        private SqlExpr ParseNotExpr()
        {
            if (IsKeyword("NOT"))
            {
                pos++;
                return new UnaryExpr { Op = "NOT", Operand = ParseNotExpr() };
            }
            return ParseCompareExpr();
        }

        private static readonly HashSet<string> ComparisonOps = new HashSet<string> { "=", "<>", "<", "<=", ">", ">=" };

        private SqlExpr ParseCompareExpr()
        {
            var left = ParseAdditive();
            if (Current.Type == SqlTokenType.Operator && ComparisonOps.Contains(Current.Text))
            {
                string op = Current.Text;
                pos++;
                bool saved = quotedIsLiteral;
                quotedIsLiteral = true;
                try
                {
                    return new BinaryExpr { Op = op, Left = left, Right = ParseAdditive() };
                }
                finally
                {
                    quotedIsLiteral = saved;
                }
            }
            if (IsKeyword("IS"))
            {
                pos++;
                bool negated = false;
                if (IsKeyword("NOT")) { pos++; negated = true; }
                ExpectKeyword("NULL");
                return new IsNullExpr { Operand = left, Negated = negated };
            }
            return left;
        }

        private SqlExpr ParseAdditive()
        {
            var left = ParseMultiply();
            while (Current.Type == SqlTokenType.Operator && (Current.Text == "+" || Current.Text == "-" || Current.Text == "||"))
            {
                string op = Current.Text;
                pos++;
                left = new BinaryExpr { Op = op, Left = left, Right = ParseMultiply() };
            }
            return left;
        }

        private SqlExpr ParseMultiply()
        {
            var left = ParseUnary();
            while (Current.Type == SqlTokenType.Star ||
                   (Current.Type == SqlTokenType.Operator && (Current.Text == "/" || Current.Text == "%")))
            {
                string op = Current.Type == SqlTokenType.Star ? "*" : Current.Text;
                pos++;
                left = new BinaryExpr { Op = op, Left = left, Right = ParseUnary() };
            }
            return left;
        }

        private SqlExpr ParseUnary()
        {
            if (Current.Type == SqlTokenType.Operator && Current.Text == "-")
            {
                pos++;
                return new UnaryExpr { Op = "-", Operand = ParseUnary() };
            }
            if (Current.Type == SqlTokenType.Operator && Current.Text == "+")
            {
                pos++;
                return ParseUnary();
            }
            return ParsePrimary();
        }

        private SqlExpr ParsePrimary()
        {
            switch (Current.Type)
            {
                case SqlTokenType.NumberLiteral:
                case SqlTokenType.Parameter:
                    return new LiteralExpr { Value = ParseValue() };

                case SqlTokenType.LParen:
                {
                    pos++;
                    var inner = ParseExpr();
                    Expect(SqlTokenType.RParen, "')'");
                    return inner;
                }

                case SqlTokenType.Keyword:
                    if (IsKeyword("NULL") || IsKeyword("TRUE") || IsKeyword("FALSE"))
                        return new LiteralExpr { Value = ParseValue() };
                    break;

                case SqlTokenType.QuotedIdentifier:
                    if (quotedIsLiteral)
                    {
                        var s = Current.Text;
                        pos++;
                        return new LiteralExpr { Value = SqlValue.OfString(s) };
                    }
                    return new ColumnExpr { Column = ParseQualifiedColumnRef() };

                case SqlTokenType.Identifier:
                    if (Peek(1).Type == SqlTokenType.LParen)
                        return ParseFunctionCall();
                    return new ColumnExpr { Column = ParseQualifiedColumnRef() };
            }

            throw new SqlParseException($"Expected expression at position {Current.Position}, found '{Current.Text}'");
        }

        private SqlExpr ParseFunctionCall()
        {
            var fn = new FunctionExpr { Name = Current.Text.ToUpperInvariant() };
            int fnPos = Current.Position;
            pos += 2; // name + '('

            {
                if (Current.Type == SqlTokenType.Star)
                {
                    if (fn.Name != "COUNT")
                        throw new SqlParseException($"'*' is only valid inside COUNT(), at position {Current.Position}");
                    pos++;
                    fn.IsStar = true;
                }
                else if (Current.Type != SqlTokenType.RParen)
                {
                    if (IsKeyword("DISTINCT"))
                    {
                        if (!fn.IsAggregate)
                            throw new SqlParseException($"DISTINCT is only valid inside an aggregate function, at position {Current.Position}");
                        pos++;
                        fn.Distinct = true;
                    }
                    fn.Args.Add(ParseExpr());
                    while (Current.Type == SqlTokenType.Comma)
                    {
                        pos++;
                        fn.Args.Add(ParseExpr());
                    }
                }
                Expect(SqlTokenType.RParen, "')'");
            }

            if (fn.IsAggregate && !fn.IsStar && fn.Args.Count != 1)
                throw new SqlParseException($"{fn.Name}() takes exactly one argument (position {fnPos}).");
            return fn;
        }

        /// <summary>
        /// Converts a general WHERE expression into the classic
        /// <see cref="WhereExpr"/> tree (column-op-literal comparisons combined
        /// with AND/OR) when possible, so index acceleration and field-typed
        /// literal coercion keep working. Returns null when the expression
        /// needs the general engine.
        /// </summary>
        private static WhereExpr TryConvertToWhereExpr(SqlExpr expr)
        {
            if (!(expr is BinaryExpr b)) return null;

            if (b.Op == "AND" || b.Op == "OR")
            {
                var l = TryConvertToWhereExpr(b.Left);
                var r = TryConvertToWhereExpr(b.Right);
                if (l == null || r == null) return null;
                return b.Op == "AND" ? (WhereExpr)new WhereAnd { Left = l, Right = r } : new WhereOr { Left = l, Right = r };
            }

            if (!ComparisonOps.Contains(b.Op)) return null;
            if (!(b.Left is ColumnExpr col) || col.Column.IsStar) return null;
            if (!(b.Right is LiteralExpr lit)) return null;

            ParadoxCompareOperator op;
            switch (b.Op)
            {
                case "=": op = ParadoxCompareOperator.Equal; break;
                case "<>": op = ParadoxCompareOperator.NotEqual; break;
                case "<": op = ParadoxCompareOperator.Less; break;
                case "<=": op = ParadoxCompareOperator.LessOrEqual; break;
                case ">": op = ParadoxCompareOperator.Greater; break;
                default: op = ParadoxCompareOperator.GreaterOrEqual; break;
            }
            return new WhereComparison { TableAlias = col.Column.TableAlias, ColumnName = col.Column.ColumnName, Operator = op, Value = lit.Value };
        }

        private JoinClause ParseJoinClause()
        {
            var join = new JoinClause { Type = JoinType.Inner };

            if (IsKeyword("LEFT"))
            {
                pos++;
                join.Type = JoinType.Left;
                if (IsKeyword("OUTER")) pos++;
            }
            else if (IsKeyword("INNER"))
            {
                pos++;
            }

            ExpectKeyword("JOIN");
            join.Table = ParseTableRef();
            ExpectKeyword("ON");

            join.Conditions = new List<JoinEquality> { ParseJoinEquality() };
            while (IsKeyword("AND"))
            {
                pos++;
                join.Conditions.Add(ParseJoinEquality());
            }

            return join;
        }

        private JoinEquality ParseJoinEquality()
        {
            var left = ParseQualifiedColumnRef();
            var opTok = Expect(SqlTokenType.Operator, "'='");
            if (opTok.Text != "=")
                throw new SqlParseException($"Only equality (=) join conditions are supported, found '{opTok.Text}' at position {opTok.Position}");
            var right = ParseQualifiedColumnRef();
            return new JoinEquality { Left = left, Right = right };
        }

        // ----------------------------------------------------------------
        // INSERT
        // ----------------------------------------------------------------

        private InsertStatement ParseInsert()
        {
            ExpectKeyword("INSERT");
            ExpectKeyword("INTO");

            var stmt = new InsertStatement();
            stmt.Table = ParseTableRef();

            if (Current.Type == SqlTokenType.LParen)
            {
                pos++;
                stmt.Columns = ParseColumnList();
                Expect(SqlTokenType.RParen, "')'");
            }

            ExpectKeyword("VALUES");
            Expect(SqlTokenType.LParen, "'('");
            stmt.Values = ParseValueList();
            Expect(SqlTokenType.RParen, "')'");

            return stmt;
        }

        private List<SqlValue> ParseValueList()
        {
            var list = new List<SqlValue> { ParseValue() };
            while (Current.Type == SqlTokenType.Comma)
            {
                pos++;
                list.Add(ParseValue());
            }
            return list;
        }

        // ----------------------------------------------------------------
        // UPDATE
        // ----------------------------------------------------------------

        private UpdateStatement ParseUpdate()
        {
            ExpectKeyword("UPDATE");

            var stmt = new UpdateStatement();
            stmt.Table = ParseTableRef();

            ExpectKeyword("SET");
            stmt.Assignments = new List<SqlAssignment> { ParseAssignment() };
            while (Current.Type == SqlTokenType.Comma)
            {
                pos++;
                stmt.Assignments.Add(ParseAssignment());
            }

            if (IsKeyword("WHERE"))
            {
                pos++;
                stmt.Where = ParseWhereExpr();
            }

            return stmt;
        }

        private SqlAssignment ParseAssignment()
        {
            string col = ParseColumnRef();
            var opTok = Expect(SqlTokenType.Operator, "'='");
            if (opTok.Text != "=")
                throw new SqlParseException($"Expected '=' in SET clause at position {opTok.Position}, found '{opTok.Text}'");
            var value = ParseValue();
            return new SqlAssignment { ColumnName = col, Value = value };
        }

        // ----------------------------------------------------------------
        // DELETE
        // ----------------------------------------------------------------

        private DeleteStatement ParseDelete()
        {
            ExpectKeyword("DELETE");
            ExpectKeyword("FROM");

            var stmt = new DeleteStatement();
            stmt.Table = ParseTableRef();

            if (IsKeyword("WHERE"))
            {
                pos++;
                stmt.Where = ParseWhereExpr();
            }

            return stmt;
        }

        // ----------------------------------------------------------------
        // Shared: table ref, column list/ref, WHERE tree, values
        // ----------------------------------------------------------------

        private TableRef ParseTableRef()
        {
            string path;
            if (Current.Type == SqlTokenType.QuotedIdentifier)
            {
                path = Current.Text;
                pos++;
            }
            else if (Current.Type == SqlTokenType.Identifier)
            {
                path = Current.Text;
                pos++;
            }
            else
            {
                throw new SqlParseException($"Expected table name at position {Current.Position}, found '{Current.Text}'");
            }

            string alias = null;
            if (IsKeyword("AS"))
            {
                pos++;
                alias = Expect(SqlTokenType.Identifier, "alias").Text;
            }
            else if (Current.Type == SqlTokenType.Identifier)
            {
                // Bare alias, e.g. 'table.db' T -- but don't consume keywords like WHERE/SET.
                alias = Current.Text;
                pos++;
            }

            return new TableRef { Path = path, Alias = alias };
        }

        private List<SqlColumnRef> ParseQualifiedColumnList()
        {
            var list = new List<SqlColumnRef> { ParseQualifiedColumnRef() };
            while (Current.Type == SqlTokenType.Comma)
            {
                pos++;
                list.Add(ParseQualifiedColumnRef());
            }
            return list;
        }

        /// <summary>
        /// Parses a column reference, preserving an optional table-alias
        /// prefix (e.g. A.'FIELD' or A.FIELD, or a bare star/alias.star) so
        /// multi-table (JOIN) statements can disambiguate columns across
        /// tables at execution time.
        /// </summary>
        private SqlColumnRef ParseQualifiedColumnRef()
        {
            string first;
            if (Current.Type == SqlTokenType.Identifier || Current.Type == SqlTokenType.QuotedIdentifier)
            {
                first = Current.Text;
                pos++;
            }
            else
            {
                throw new SqlParseException($"Expected column name at position {Current.Position}, found '{Current.Text}'");
            }

            if (Current.Type == SqlTokenType.Dot)
            {
                pos++;
                if (Current.Type == SqlTokenType.Identifier || Current.Type == SqlTokenType.QuotedIdentifier)
                {
                    var second = Current.Text;
                    pos++;
                    return new SqlColumnRef { TableAlias = first, ColumnName = second };
                }
                if (Current.Type == SqlTokenType.Star)
                {
                    pos++;
                    return new SqlColumnRef { TableAlias = first, ColumnName = "*" };
                }
                throw new SqlParseException($"Expected column name after '.' at position {Current.Position}");
            }

            return new SqlColumnRef { ColumnName = first };
        }

        private List<string> ParseColumnList()
        {
            var list = new List<string> { ParseColumnRef() };
            while (Current.Type == SqlTokenType.Comma)
            {
                pos++;
                list.Add(ParseColumnRef());
            }
            return list;
        }

        /// <summary>
        /// Parses a column reference, tolerating an optional table-alias
        /// prefix (e.g. T.'FIELD' or T.FIELD) which is discarded since v1
        /// only supports single-table statements.
        /// </summary>
        private string ParseColumnRef()
        {
            string first;
            if (Current.Type == SqlTokenType.Identifier || Current.Type == SqlTokenType.QuotedIdentifier)
            {
                first = Current.Text;
                pos++;
            }
            else
            {
                throw new SqlParseException($"Expected column name at position {Current.Position}, found '{Current.Text}'");
            }

            if (Current.Type == SqlTokenType.Dot)
            {
                pos++;
                if (Current.Type == SqlTokenType.Identifier || Current.Type == SqlTokenType.QuotedIdentifier)
                {
                    var second = Current.Text;
                    pos++;
                    return second; // discard the alias prefix
                }
                if (Current.Type == SqlTokenType.Star)
                {
                    // alias.* -- since only single-table statements are supported,
                    // this is equivalent to a bare '*'.
                    pos++;
                    return "*";
                }
                throw new SqlParseException($"Expected column name after '.' at position {Current.Position}");
            }

            return first;
        }

        private WhereExpr ParseWhereExpr() => ParseOr();

        private WhereExpr ParseOr()
        {
            var left = ParseAnd();
            while (IsKeyword("OR"))
            {
                pos++;
                var right = ParseAnd();
                left = new WhereOr { Left = left, Right = right };
            }
            return left;
        }

        private WhereExpr ParseAnd()
        {
            var left = ParseComparisonOrGroup();
            while (IsKeyword("AND"))
            {
                pos++;
                var right = ParseComparisonOrGroup();
                left = new WhereAnd { Left = left, Right = right };
            }
            return left;
        }

        private WhereExpr ParseComparisonOrGroup()
        {
            if (Current.Type == SqlTokenType.LParen)
            {
                pos++;
                var inner = ParseWhereExpr();
                Expect(SqlTokenType.RParen, "')'");
                return inner;
            }

            var left = ParseQualifiedColumnRef();
            var opTok = Expect(SqlTokenType.Operator, "comparison operator");
            var op = MapOperator(opTok.Text);
            var value = ParseValue();

            return new WhereComparison { TableAlias = left.TableAlias, ColumnName = left.ColumnName, Operator = op, Value = value };
        }

        private ParadoxCompareOperator MapOperator(string opText)
        {
            switch (opText)
            {
                case "=": return ParadoxCompareOperator.Equal;
                case "<>": return ParadoxCompareOperator.NotEqual;
                case "<": return ParadoxCompareOperator.Less;
                case "<=": return ParadoxCompareOperator.LessOrEqual;
                case ">": return ParadoxCompareOperator.Greater;
                case ">=": return ParadoxCompareOperator.GreaterOrEqual;
                default: throw new SqlParseException($"Unsupported operator '{opText}'");
            }
        }

        private SqlValue ParseValue()
        {
            if (Current.Type == SqlTokenType.QuotedIdentifier)
            {
                var s = Current.Text;
                pos++;
                return SqlValue.OfString(s);
            }
            if (Current.Type == SqlTokenType.NumberLiteral)
            {
                var s = Current.Text;
                pos++;
                return SqlValue.OfNumber(double.Parse(s, CultureInfo.InvariantCulture));
            }
            if (Current.Type == SqlTokenType.Parameter)
            {
                string name = Current.Text;
                pos++;
                if (string.IsNullOrEmpty(name))
                    name = "?" + positionalParameterCount++; // synthetic name for positional '?' placeholders
                return SqlValue.OfParameter(name);
            }
            if (IsKeyword("TRUE")) { pos++; return SqlValue.OfBool(true); }
            if (IsKeyword("FALSE")) { pos++; return SqlValue.OfBool(false); }
            if (IsKeyword("NULL")) { pos++; return SqlValue.OfNull(); }

            throw new SqlParseException($"Expected value literal at position {Current.Position}, found '{Current.Text}'");
        }
    }
}
