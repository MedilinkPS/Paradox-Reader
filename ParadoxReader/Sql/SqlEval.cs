using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace ParadoxReader.Sql
{
    /// <summary>
    /// Value semantics for the general SQL expression engine: arithmetic,
    /// comparison, three-valued logic, scalar functions, and result-type
    /// inference. NULL propagates through arithmetic and comparisons; a NULL
    /// predicate result is treated as false by WHERE/HAVING.
    /// </summary>
    internal static class SqlEval
    {
        // ----------------------------------------------------------------
        // Comparison
        // ----------------------------------------------------------------

        public static bool IsNumeric(object v) =>
            v is short || v is int || v is long || v is double || v is float || v is decimal || v is byte;

        /// <summary>
        /// Compares two non-null values. Numbers compare numerically across
        /// CLR types; strings compare ordinally (matching index/WHERE
        /// behavior); otherwise falls back to the default comparer.
        /// </summary>
        public static int Compare(object a, object b)
        {
            if (IsNumeric(a) && IsNumeric(b))
            {
                if (a is decimal || b is decimal)
                    return Convert.ToDecimal(a, CultureInfo.InvariantCulture).CompareTo(Convert.ToDecimal(b, CultureInfo.InvariantCulture));
                return Convert.ToDouble(a, CultureInfo.InvariantCulture).CompareTo(Convert.ToDouble(b, CultureInfo.InvariantCulture));
            }
            if (a is string sa && b is string sb)
                return string.CompareOrdinal(sa, sb);
            if (a is DateTime da && b is string sdb && TryParseDate(sdb, out var db))
                return da.CompareTo(db);
            if (a is string sda && b is DateTime db2 && TryParseDate(sda, out var da2))
                return da2.CompareTo(db2);
            if (a is TimeSpan ta && b is string stb && TimeSpan.TryParse(stb, CultureInfo.InvariantCulture, out var tb))
                return ta.CompareTo(tb);
            if (a is string sta && b is TimeSpan tb2 && TimeSpan.TryParse(sta, CultureInfo.InvariantCulture, out var ta2))
                return ta2.CompareTo(tb2);
            if (a.GetType() != b.GetType())
            {
                if (IsNumeric(a) && b is string nb && double.TryParse(nb, NumberStyles.Float, CultureInfo.InvariantCulture, out var dnb))
                    return Convert.ToDouble(a, CultureInfo.InvariantCulture).CompareTo(dnb);
                if (a is string na && IsNumeric(b) && double.TryParse(na, NumberStyles.Float, CultureInfo.InvariantCulture, out var dna))
                    return dna.CompareTo(Convert.ToDouble(b, CultureInfo.InvariantCulture));
                throw new SqlExecutionException($"Cannot compare {a.GetType().Name} '{a}' with {b.GetType().Name} '{b}'.");
            }
            return System.Collections.Comparer.Default.Compare(a, b);
        }

        private static bool TryParseDate(string s, out DateTime d) =>
            DateTime.TryParse(s, CultureInfo.InvariantCulture, DateTimeStyles.None, out d) ||
            DateTime.TryParse(s, CultureInfo.CurrentCulture, DateTimeStyles.None, out d);

        /// <summary>Comparer for ORDER BY: NULLs sort first ascending (last descending).</summary>
        public static int CompareForSort(object a, object b)
        {
            if (a == null) return b == null ? 0 : -1;
            if (b == null) return 1;
            return Compare(a, b);
        }

        public static object Truth(bool? b) => b.HasValue ? (object)b.Value : null;

        /// <summary>Interprets a value as a SQL boolean (null = unknown).</summary>
        public static bool? ToBool(object v)
        {
            switch (v)
            {
                case null: return null;
                case bool b: return b;
                default:
                    if (IsNumeric(v)) return Convert.ToDouble(v, CultureInfo.InvariantCulture) != 0;
                    throw new SqlExecutionException($"Value '{v}' is not a boolean condition.");
            }
        }

        // ----------------------------------------------------------------
        // Operators
        // ----------------------------------------------------------------

        public static object Binary(string op, object l, object r)
        {
            switch (op)
            {
                case "=": return l == null || r == null ? null : (object)(Compare(l, r) == 0);
                case "<>": return l == null || r == null ? null : (object)(Compare(l, r) != 0);
                case "<": return l == null || r == null ? null : (object)(Compare(l, r) < 0);
                case "<=": return l == null || r == null ? null : (object)(Compare(l, r) <= 0);
                case ">": return l == null || r == null ? null : (object)(Compare(l, r) > 0);
                case ">=": return l == null || r == null ? null : (object)(Compare(l, r) >= 0);
                case "||":
                    if (l == null || r == null) return null;
                    return ToText(l) + ToText(r);
            }

            if (l == null || r == null) return null;

            // Date/time arithmetic.
            if (op == "+" || op == "-")
            {
                if (l is DateTime dl && IsNumeric(r))
                    return dl.AddDays(op == "+" ? ToDouble(r) : -ToDouble(r));
                if (op == "+" && IsNumeric(l) && r is DateTime dr)
                    return dr.AddDays(ToDouble(l));
                if (op == "-" && l is DateTime d1 && r is DateTime d2)
                    return (d1 - d2).TotalDays;
                if (l is DateTime dt && r is TimeSpan ts)
                    return op == "+" ? dt + ts : dt - ts;
                if (l is TimeSpan t1 && r is TimeSpan t2)
                    return op == "+" ? t1 + t2 : t1 - t2;
                if (op == "+" && l is string ls && r is string rs)
                    return ls + rs;
            }

            if (!IsNumeric(l) || !IsNumeric(r))
                throw new SqlExecutionException($"Operator '{op}' cannot be applied to {l.GetType().Name} '{l}' and {r.GetType().Name} '{r}'.");

            if (l is decimal || r is decimal)
            {
                decimal a = Convert.ToDecimal(l, CultureInfo.InvariantCulture), b = Convert.ToDecimal(r, CultureInfo.InvariantCulture);
                switch (op)
                {
                    case "+": return a + b;
                    case "-": return a - b;
                    case "*": return a * b;
                    case "/": return b == 0 ? null : (object)(a / b);
                    case "%": return b == 0 ? null : (object)(a % b);
                }
            }
            else if (IsIntegral(l) && IsIntegral(r))
            {
                long a = Convert.ToInt64(l, CultureInfo.InvariantCulture), b = Convert.ToInt64(r, CultureInfo.InvariantCulture);
                switch (op)
                {
                    case "+": return a + b;
                    case "-": return a - b;
                    case "*": return a * b;
                    // Division of integers yields a decimal-precision result, as users
                    // generally expect from desktop database tools (not truncation).
                    case "/": return b == 0 ? null : (object)((double)a / b);
                    case "%": return b == 0 ? null : (object)(a % b);
                }
            }
            else
            {
                double a = ToDouble(l), b = ToDouble(r);
                switch (op)
                {
                    case "+": return a + b;
                    case "-": return a - b;
                    case "*": return a * b;
                    case "/": return b == 0 ? null : (object)(a / b);
                    case "%": return b == 0 ? null : (object)(a % b);
                }
            }
            throw new SqlExecutionException($"Unsupported operator '{op}'.");
        }

        private static bool IsIntegral(object v) => v is short || v is int || v is long || v is byte;

        public static object Negate(object v)
        {
            switch (v)
            {
                case null: return null;
                case short s: return -(long)s;
                case int i: return -(long)i;
                case long l: return -l;
                case decimal m: return -m;
                case TimeSpan t: return -t;
                default:
                    if (IsNumeric(v)) return -ToDouble(v);
                    throw new SqlExecutionException($"Cannot negate {v.GetType().Name} '{v}'.");
            }
        }

        public static double ToDouble(object v)
        {
            if (v is TimeSpan ts) return ts.TotalMilliseconds;
            if (v is string s && double.TryParse(s, NumberStyles.Float, CultureInfo.InvariantCulture, out var d)) return d;
            try { return Convert.ToDouble(v, CultureInfo.InvariantCulture); }
            catch (Exception ex) when (ex is InvalidCastException || ex is FormatException)
            {
                throw new SqlExecutionException($"Value '{v}' of type {v.GetType().Name} is not numeric.");
            }
        }

        public static string ToText(object v)
        {
            switch (v)
            {
                case null: return null;
                case string s: return s;
                case DateTime d: return d.TimeOfDay == TimeSpan.Zero ? d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) : d.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
                case IFormattable f: return f.ToString(null, CultureInfo.InvariantCulture);
                default: return v.ToString();
            }
        }

        // ----------------------------------------------------------------
        // Scalar functions
        // ----------------------------------------------------------------

        public static readonly HashSet<string> ScalarFunctions = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "UPPER", "LOWER", "TRIM", "LTRIM", "RTRIM", "LENGTH", "LEN", "SUBSTRING", "SUBSTR",
            "ABS", "ROUND", "FLOOR", "CEILING", "CEIL",
            "COALESCE", "IFNULL", "ISNULL", "NULLIF",
            "YEAR", "MONTH", "DAY", "CAST_INT", "CAST_FLOAT", "CAST_TEXT"
        };

        public static object CallScalar(string name, object[] args)
        {
            switch (name)
            {
                case "UPPER": Arity(name, args, 1); return args[0] == null ? null : ToText(args[0]).ToUpperInvariant();
                case "LOWER": Arity(name, args, 1); return args[0] == null ? null : ToText(args[0]).ToLowerInvariant();
                case "TRIM": Arity(name, args, 1); return args[0] == null ? null : ToText(args[0]).Trim();
                case "LTRIM": Arity(name, args, 1); return args[0] == null ? null : ToText(args[0]).TrimStart();
                case "RTRIM": Arity(name, args, 1); return args[0] == null ? null : ToText(args[0]).TrimEnd();
                case "LEN":
                case "LENGTH": Arity(name, args, 1); return args[0] == null ? null : (object)(long)ToText(args[0]).Length;
                case "SUBSTR":
                case "SUBSTRING":
                {
                    if (args.Length < 2 || args.Length > 3)
                        throw new SqlExecutionException($"{name}() takes 2 or 3 arguments (text, start[, length]).");
                    if (args.Any(a => a == null)) return null;
                    string s = ToText(args[0]);
                    int start = Math.Max(1, (int)ToDouble(args[1])) - 1;
                    if (start >= s.Length) return string.Empty;
                    int len = args.Length == 3 ? Math.Max(0, (int)ToDouble(args[2])) : s.Length - start;
                    return s.Substring(start, Math.Min(len, s.Length - start));
                }
                case "ABS":
                    Arity(name, args, 1);
                    if (args[0] == null) return null;
                    if (args[0] is decimal m) return Math.Abs(m);
                    if (IsIntegral(args[0])) return Math.Abs(Convert.ToInt64(args[0], CultureInfo.InvariantCulture));
                    return Math.Abs(ToDouble(args[0]));
                case "ROUND":
                {
                    if (args.Length < 1 || args.Length > 2)
                        throw new SqlExecutionException("ROUND() takes 1 or 2 arguments (value[, digits]).");
                    if (args.Any(a => a == null)) return null;
                    int digits = args.Length == 2 ? (int)ToDouble(args[1]) : 0;
                    if (args[0] is decimal dm) return Math.Round(dm, Math.Max(0, digits), MidpointRounding.AwayFromZero);
                    double v = ToDouble(args[0]);
                    if (digits >= 0) return Math.Round(v, Math.Min(15, digits), MidpointRounding.AwayFromZero);
                    double scale = Math.Pow(10, -digits);
                    return Math.Round(v / scale, MidpointRounding.AwayFromZero) * scale;
                }
                case "FLOOR": Arity(name, args, 1); return args[0] == null ? null : (object)Math.Floor(ToDouble(args[0]));
                case "CEIL":
                case "CEILING": Arity(name, args, 1); return args[0] == null ? null : (object)Math.Ceiling(ToDouble(args[0]));
                case "COALESCE":
                case "IFNULL":
                case "ISNULL":
                    if (args.Length == 0) throw new SqlExecutionException($"{name}() requires at least one argument.");
                    return args.FirstOrDefault(a => a != null);
                case "NULLIF":
                    Arity(name, args, 2);
                    if (args[0] == null) return null;
                    return args[1] != null && Compare(args[0], args[1]) == 0 ? null : args[0];
                case "YEAR": Arity(name, args, 1); return args[0] == null ? null : (object)(long)ToDate(args[0], name).Year;
                case "MONTH": Arity(name, args, 1); return args[0] == null ? null : (object)(long)ToDate(args[0], name).Month;
                case "DAY": Arity(name, args, 1); return args[0] == null ? null : (object)(long)ToDate(args[0], name).Day;
                case "CAST_INT": Arity(name, args, 1); return args[0] == null ? null : (object)(long)Math.Truncate(ToDouble(args[0]));
                case "CAST_FLOAT": Arity(name, args, 1); return args[0] == null ? null : (object)ToDouble(args[0]);
                case "CAST_TEXT": Arity(name, args, 1); return ToText(args[0]);
                default:
                    throw new SqlExecutionException($"Unknown function '{name}'.");
            }
        }

        private static DateTime ToDate(object v, string fn)
        {
            if (v is DateTime d) return d;
            if (v is string s && TryParseDate(s, out var parsed)) return parsed;
            throw new SqlExecutionException($"{fn}() requires a date value, got '{v}'.");
        }

        private static void Arity(string name, object[] args, int n)
        {
            if (args.Length != n)
                throw new SqlExecutionException($"{name}() takes {n} argument(s), got {args.Length}.");
        }

        // ----------------------------------------------------------------
        // Result-column typing
        // ----------------------------------------------------------------

        /// <summary>
        /// Picks a DataTable column type for computed values: the common type
        /// if all non-null values share one, a widened numeric type for mixed
        /// numbers, otherwise object.
        /// </summary>
        public static Type InferColumnType(IEnumerable<object> values, Type fallback)
        {
            Type common = null;
            bool allNumeric = true, anyDecimal = false, anyFloat = false;
            foreach (var v in values)
            {
                if (v == null) continue;
                var t = v.GetType();
                if (common == null) common = t;
                else if (common != t) common = typeof(object);
                if (IsNumeric(v))
                {
                    if (v is decimal) anyDecimal = true;
                    else if (v is double || v is float) anyFloat = true;
                }
                else allNumeric = false;
            }
            if (common == null) return fallback ?? typeof(string);
            if (common != typeof(object)) return common;
            if (allNumeric) return anyFloat ? typeof(double) : anyDecimal ? typeof(decimal) : typeof(long);
            return typeof(object);
        }
    }
}
