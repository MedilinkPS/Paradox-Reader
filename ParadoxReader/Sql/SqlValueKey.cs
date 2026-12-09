using System;

namespace ParadoxReader.Sql
{
    /// <summary>
    /// Hashable composite key over SQL values, used for hash joins, GROUP BY,
    /// DISTINCT and aggregate DISTINCT. Numeric values of different CLR types
    /// (short/int/long/double/decimal) compare equal when numerically equal,
    /// matching <see cref="SqlEval.Compare"/> semantics.
    /// </summary>
    internal sealed class SqlValueKey : IEquatable<SqlValueKey>
    {
        private readonly object[] values;
        private readonly int hash;

        private SqlValueKey(object[] values)
        {
            this.values = values;
            int h = 17;
            for (int i = 0; i < values.Length; i++)
            {
                values[i] = Normalize(values[i]);
                h = unchecked(h * 31 + (values[i]?.GetHashCode() ?? 0));
            }
            hash = h;
        }

        /// <summary>Builds a key from values; the array is normalized in place and retained.</summary>
        public static SqlValueKey ForJoin(object[] values) => new SqlValueKey(values);

        /// <summary>Builds a key from a copy of the values (callers keep their array).</summary>
        public static SqlValueKey Of(object[] values) => new SqlValueKey((object[])values.Clone());

        public static SqlValueKey Of(object value) => new SqlValueKey(new[] { value });

        private static object Normalize(object v)
        {
            switch (v)
            {
                case null: return null;
                case DBNull _: return null;
                case short s: return (double)s;
                case int i: return (double)i;
                case long l: return (double)l;
                case float f: return (double)f;
                case decimal m: return (double)m;
                case byte[] b: return Convert.ToBase64String(b);
                default: return v;
            }
        }

        public bool Equals(SqlValueKey other)
        {
            if (other == null || other.hash != hash || other.values.Length != values.Length) return false;
            for (int i = 0; i < values.Length; i++)
                if (!Equals(values[i], other.values[i])) return false;
            return true;
        }

        public override bool Equals(object obj) => Equals(obj as SqlValueKey);

        public override int GetHashCode() => hash;
    }
}
