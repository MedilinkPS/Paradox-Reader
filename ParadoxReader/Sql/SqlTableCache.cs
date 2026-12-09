using System;
using System.Collections.Generic;
using System.IO;

namespace ParadoxReader.Sql
{
    /// <summary>
    /// Memory-budgeted, least-recently-used cache of fully materialized table
    /// contents, shared by all SELECT statements executed on one
    /// <see cref="ParadoxSqlExecutor"/> (i.e. one open
    /// <see cref="ParadoxConnection"/>). Repeated joins/aggregations over the
    /// same tables then avoid re-reading and re-decoding every block.
    ///
    /// A table is only cached when its estimated in-memory size fits the
    /// budget (evicting least-recently-used tables as needed); otherwise
    /// callers fall back to streaming reads. Entries are invalidated by
    /// INSERT/UPDATE/DELETE through the executor, and validated against the
    /// .DB file's length and last-write time on every lookup so external
    /// writers (BDE, other processes) are detected.
    /// </summary>
    internal sealed class SqlTableCache
    {
        private sealed class Entry
        {
            public List<ParadoxRecord> Rows;
            public long Length;
            public DateTime LastWriteUtc;
            public long EstimatedBytes;
            public LinkedListNode<string> LruNode;
        }

        private readonly Dictionary<string, Entry> entries = new Dictionary<string, Entry>(StringComparer.OrdinalIgnoreCase);
        private readonly LinkedList<string> lru = new LinkedList<string>();
        private long usedBytes;

        /// <summary>
        /// Maximum total estimated bytes of cached rows. Defaults to a quarter
        /// of the memory available to the process (capped at 1 GB, minimum
        /// 64 MB). Set to 0 to disable caching.
        /// </summary>
        public long BudgetBytes { get; set; } = DefaultBudget();

        private static long DefaultBudget()
        {
            const long min = 64L * 1024 * 1024;
#if NETCOREAPP
            const long max = 1024L * 1024 * 1024;
            long available = GC.GetGCMemoryInfo().TotalAvailableMemoryBytes;
            if (available > 0)
                return Math.Max(min, Math.Min(max, available / 4));
#endif
            // 32-bit processes have a much smaller address space.
            return Environment.Is64BitProcess ? 512L * 1024 * 1024 : min * 2;
        }

        /// <summary>
        /// Returns the table's rows, from cache when valid, otherwise read
        /// fully and cached if they fit the budget. Returns null when the table
        /// is too large to cache, in which case the caller should stream.
        /// </summary>
        public List<ParadoxRecord> TryGet(ParadoxTableFile table)
        {
            if (BudgetBytes <= 0) return null;

            string path = table.FilePath;
            if (path == null) return null;

            FileInfo fi;
            try
            {
                fi = new FileInfo(path);
                if (!fi.Exists) return null;
            }
            catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException || ex is ArgumentException)
            {
                return null;
            }

            if (entries.TryGetValue(path, out var entry))
            {
                if (entry.Length == fi.Length && entry.LastWriteUtc == fi.LastWriteTimeUtc)
                {
                    lru.Remove(entry.LruNode);
                    lru.AddFirst(entry.LruNode);
                    return entry.Rows;
                }
                Remove(path);
            }

            long estimate = Estimate(table, fi.Length);
            if (estimate > BudgetBytes) return null;

            while (usedBytes + estimate > BudgetBytes && lru.Last != null)
                Remove(lru.Last.Value);

            var rows = new List<ParadoxRecord>(Math.Max(0, table.RecordCount));
            foreach (var rec in table.Enumerate())
                rows.Add(rec);

            entry = new Entry
            {
                Rows = rows,
                Length = fi.Length,
                LastWriteUtc = fi.LastWriteTimeUtc,
                EstimatedBytes = estimate,
                LruNode = lru.AddFirst(path),
            };
            entries[path] = entry;
            usedBytes += estimate;
            return rows;
        }

        /// <summary>
        /// Rough in-memory footprint: the raw block data each record keeps a
        /// reference to, plus per-record object/array overhead and a boxed
        /// value per field.
        /// </summary>
        private static long Estimate(ParadoxTableFile table, long fileLength)
        {
            long perRecord = 64 + table.FieldTypes.Length * 40L;
            return fileLength + (long)Math.Max(0, table.RecordCount) * perRecord;
        }

        public void Invalidate(string path)
        {
            if (path != null && entries.ContainsKey(path))
                Remove(path);
        }

        public void Clear()
        {
            entries.Clear();
            lru.Clear();
            usedBytes = 0;
        }

        private void Remove(string path)
        {
            if (!entries.TryGetValue(path, out var entry)) return;
            lru.Remove(entry.LruNode);
            usedBytes -= entry.EstimatedBytes;
            entries.Remove(path);
        }
    }
}
