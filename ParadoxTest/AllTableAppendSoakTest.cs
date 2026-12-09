using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using ParadoxReader;

namespace ParadoxTest
{
    /// <summary>
    /// Long-running version of <see cref="AllTableWriteComparisonTest"/>. For every *.db table in the
    /// legacy data folder and for each pass, appends the SAME set of N generated rows (in batches) with
    /// (1) the legacy WriteRows tool and (2) ParadoxReader, starting from the original table each time.
    /// After every batch the indexes are verified (record count, PX lookup and Xnn/Ynn lookup of the
    /// table's records), and at the end of each side Pdxrbld is run to confirm the table rebuilds cleanly.
    /// Finally legacy vs reader (and their rebuilt versions) are compared byte-for-byte.
    /// Output: C:\temp\alltablesoak_[stamp]\[pass]\[table]\... plus summary.csv.
    /// Usage: ParadoxTest.exe alltablesoak [rowsPerTable=200] [batchSize=25] [passes=3] [dataFolder|-] [filter|-] [maxTables]
    /// </summary>
    internal static class AllTableAppendSoakTest
    {
        private const int VerifySampleExisting = 200;

        public static int Run(int rowsPerTable, int batchSize, int passes, string dataFolder = null, string filter = null, int maxTables = int.MaxValue)
        {
            dataFolder = dataFolder ?? LegacyWriteRows.LegacyWriteRowsDatabaseFolderPath;
            if (!Pdxrbld.IsAvailable) { Console.WriteLine("[alltablesoak] Pdxrbld.exe not configured/found."); return 1; }
            rowsPerTable = Math.Max(1, rowsPerTable);
            batchSize = Math.Max(1, Math.Min(batchSize, rowsPerTable));
            passes = Math.Max(1, passes);

            var root = Path.Combine(@"C:\temp", "alltablesoak_" + DateTime.Now.ToString("yyyyMMdd_HHmmss"));
            Directory.CreateDirectory(root);
            var summaryPath = Path.Combine(root, "summary.csv");
            File.WriteAllText(summaryPath, "Pass,Table,DbBytes,Rows,Batches,LegacyWrite,LegacyVerify,LegacyRebuildClean,ReaderWrite,ReaderVerify,ReaderRebuildClean,DbSame,PxSame,SecondarySame,RebuiltSame,Seconds,Notes" + Environment.NewLine);
            Console.WriteLine($"[alltablesoak] output: {root}  rows/table={rowsPerTable} batch={batchSize} passes={passes}");

            LegacyWriteRows.MaxAttempts = 1;
            LegacyWriteRows.InterWriteDelayMs = 500;

            var tables = Directory.GetFiles(dataFolder, "*.db")
                .Select(Path.GetFileNameWithoutExtension)
                .Where(t => !string.Equals(t, "Thumbs", StringComparison.OrdinalIgnoreCase))
                .Where(t => string.IsNullOrEmpty(filter) || (filter.IndexOf(',') >= 0 ? filter.Split(',').Any(f => string.Equals(f.Trim(), t, StringComparison.OrdinalIgnoreCase)) : t.IndexOf(filter, StringComparison.OrdinalIgnoreCase) >= 0))
                .OrderBy(t => t, StringComparer.OrdinalIgnoreCase)
                .Take(maxTables)
                .ToList();

            int failures = 0;
            for (int pass = 1; pass <= passes; pass++)
            {
                int n = 0;
                foreach (var table in tables)
                {
                    n++;
                    Console.WriteLine($"=== pass {pass}/{passes} [{n}/{tables.Count}] {table} ===");
                    var sw = System.Diagnostics.Stopwatch.StartNew();
                    string line;
                    try { line = RunTable(dataFolder, table, Path.Combine(root, "pass" + pass, table), rowsPerTable, batchSize, pass, ref failures); }
                    catch (Exception ex) { failures++; line = $"{table},,,,,,,,,,,,,,,\"FATAL {AllTableWriteComparisonTest.Csv(ex.Message)}\""; Console.WriteLine("  FATAL: " + ex.Message); }
                    File.AppendAllText(summaryPath, $"{pass},{line.Replace(",,SECONDS,", $",{sw.Elapsed.TotalSeconds:F0},")}" + Environment.NewLine);
                }
            }
            Console.WriteLine($"[alltablesoak] done. failures={failures} summary: {summaryPath}");
            return failures == 0 ? 0 : 2;
        }

        private static string RunTable(string dataFolder, string table, string dir, int rowsPerTable, int batchSize, int pass, ref int failures)
        {
            var original = Path.Combine(dir, "0_original");
            var notes = new List<string>();
            AllTableWriteComparisonTest.Cleanup(dataFolder, table);
            if (BinaryComparisonTest.CopyTableSet(dataFolder, table, original, table).Count == 0)
                return $"{table},,,,,,,,,,,,,,SECONDS,no files".Replace(",SECONDS,", ",,SECONDS,");

            long dbBytes = new FileInfo(Path.Combine(original, table + ".db")).Length;
            long familyBytes = BinaryComparisonTest.FindTableFiles(original, table).Sum(f => new FileInfo(f).Length);
            int rebuildTimeoutMs = (int)Math.Min(1200000, 30000 + familyBytes / (10L * 1024 * 1024) * 30000 + rowsPerTable * 100L);

            List<object[]> rows; string[] names;
            try
            {
                using (var t = ParadoxTableFile.OpenReadOnly(Path.Combine(original, table + ".db")))
                {
                    if (t.IsEncrypted) notes.Add("encrypted");
                    names = t.FieldNames;
                    rows = BuildRows(t, rowsPerTable, pass);
                }
            }
            catch (Exception ex)
            {
                return $"{table},{dbBytes},,,,,,,,,,,,,SECONDS,\"read failed: {AllTableWriteComparisonTest.Csv(ex.Message)}\"".Replace(",SECONDS,", ",,SECONDS,");
            }
            File.WriteAllText(Path.Combine(dir, "rows.txt"), string.Join(Environment.NewLine + "----" + Environment.NewLine,
                rows.Select(r => string.Join(Environment.NewLine, names.Select((nm, i) => $"{nm} = {AllTableWriteComparisonTest.Fmt(r[i])}")))));

            var batches = new List<List<object[]>>();
            for (int i = 0; i < rows.Count; i += batchSize) batches.Add(rows.Skip(i).Take(batchSize).ToList());

            string legacyOk = "OK", readerOk = "OK", legacyVerify = "", readerVerify = "", legacyClean = "", readerClean = "";
            var verifyLog = new StringBuilder();
            try
            {
                // ---- legacy ------------------------------------------------------------
                LegacyWriteRows.ProcessTimeoutMs = 5000 + batchSize * 1000;
                int appended = 0;
                foreach (var batch in batches)
                {
                    var items = batch.Select(r => (table + ".db", ToDict(names, r))).ToList();
                    legacyOk = AllTableWriteComparisonTest.Stage(() =>
                    {
                        if (!LegacyWriteRows.WriteRows(items)) throw new Exception("WriteRows returned false");
                    }, LegacyWriteRows.ProcessTimeoutMs * 2);
                    AllTableWriteComparisonTest.Cleanup(dataFolder, table);
                    if (legacyOk != "OK") break;
                    appended += batch.Count;
                    legacyVerify = Verify(dataFolder, table, original, appended, "legacy", verifyLog);
                    if (legacyVerify != "OK") break;
                }
                BinaryComparisonTest.CopyTableSet(dataFolder, table, Path.Combine(dir, "1_legacy"), table);
                if (legacyOk == "OK") legacyClean = AllTableWriteComparisonTest.Rebuild(dataFolder, table, rebuildTimeoutMs, Path.Combine(dir, "1_legacy_pdxrbld.log"));
                BinaryComparisonTest.CopyTableSet(dataFolder, table, Path.Combine(dir, "2_legacy_rebuilt"), table);
                AllTableWriteComparisonTest.Restore(original, dataFolder, table);

                // ---- ParadoxReader -----------------------------------------------------
                appended = 0;
                foreach (var batch in batches)
                {
                    readerOk = AllTableWriteComparisonTest.Stage(() =>
                    {
                        using (var t = new ParadoxTableFile(Path.Combine(dataFolder, table + ".db")))
                            foreach (var r in batch) t.AppendRecord((object[])r.Clone());
                    }, 5000 + batch.Count * 1000);
                    AllTableWriteComparisonTest.Cleanup(dataFolder, table);
                    if (readerOk != "OK") break;
                    appended += batch.Count;
                    readerVerify = Verify(dataFolder, table, original, appended, "reader", verifyLog);
                    if (readerVerify != "OK") break;
                }
                BinaryComparisonTest.CopyTableSet(dataFolder, table, Path.Combine(dir, "3_reader"), table);
                if (readerOk == "OK") readerClean = AllTableWriteComparisonTest.Rebuild(dataFolder, table, rebuildTimeoutMs, Path.Combine(dir, "3_reader_pdxrbld.log"));
                BinaryComparisonTest.CopyTableSet(dataFolder, table, Path.Combine(dir, "4_reader_rebuilt"), table);
            }
            finally
            {
                AllTableWriteComparisonTest.Restore(original, dataFolder, table);
            }
            File.WriteAllText(Path.Combine(dir, "verify.txt"), verifyLog.ToString());

            var report = new StringBuilder();
            string L = Path.Combine(dir, "1_legacy"), LR = Path.Combine(dir, "2_legacy_rebuilt");
            string R = Path.Combine(dir, "3_reader"), RR = Path.Combine(dir, "4_reader_rebuilt");
            string dbSame = "", pxSame = "", secSame = "", rbSame = "";
            if (legacyOk == "OK" && readerOk == "OK")
            {
                BinaryComparisonTest.CompareTableSets(L, table, R, table, "legacy", "reader", report);
                dbSame = AllTableWriteComparisonTest.Same(L, R, table, f => f == ".db");
                pxSame = AllTableWriteComparisonTest.Same(L, R, table, f => f == ".px");
                secSame = AllTableWriteComparisonTest.Same(L, R, table, f => f.StartsWith(".x") || f.StartsWith(".y"));
                rbSame = BinaryComparisonTest.CompareTableSets(LR, table, RR, table, "legacy_rebuilt", "reader_rebuilt", report).ToString();
            }
            File.WriteAllText(Path.Combine(dir, "report.txt"), report.ToString());

            bool readerFailed = readerOk != "OK" || readerVerify != "OK" || readerClean != "True";
            if (readerFailed) failures++;
            Console.WriteLine($"  legacy={legacyOk}/{legacyVerify}/rebuild={legacyClean} | reader={readerOk}/{readerVerify}/rebuild={readerClean} | db={dbSame} px={pxSame} sec={secSame} rebuilt={rbSame}{(readerFailed ? "  <-- READER FAIL" : "")}");
            return string.Join(",", table, dbBytes, rows.Count, batches.Count,
                AllTableWriteComparisonTest.Csv(legacyOk), AllTableWriteComparisonTest.Csv(legacyVerify), legacyClean,
                AllTableWriteComparisonTest.Csv(readerOk), AllTableWriteComparisonTest.Csv(readerVerify), readerClean,
                dbSame, pxSame, secSame, rbSame, "SECONDS",
                "\"" + AllTableWriteComparisonTest.Csv(string.Join("; ", notes)) + "\"").Replace(",SECONDS,", ",,SECONDS,");
        }

        /// <summary>
        /// Generates <paramref name="count"/> distinct rows: integer fields are sequential above the table's
        /// current maximum (so integer primary keys never collide), other fields random.
        /// </summary>
        private static List<object[]> BuildRows(ParadoxTableFile t, int count, int pass)
        {
            var types = t.FieldTypes;
            var first = AllTableWriteComparisonTest.BuildRow(t);
            var rows = new List<object[]> { first };
            var seenAlphaKeys = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            for (int k = 1; k < count; k++)
            {
                object[] r = null;
                for (int attempt = 0; attempt < 20; attempt++)
                {
                    r = AllTableWriteComparisonTest.BuildRow(t);
                    for (int i = 0; i < types.Length; i++)
                    {
                        if (types[i].fType == ParadoxFieldTypes.Short && first[i] != null)
                            r[i] = (short)Math.Min(short.MaxValue, Convert.ToInt64(first[i]) + k);
                        else if (types[i].fType == ParadoxFieldTypes.Long && first[i] != null)
                            r[i] = (int)Math.Min(int.MaxValue, Convert.ToInt64(first[i]) + k);
                    }
                    if (seenAlphaKeys.Add(KeyOf(t, r))) break;
                }
                rows.Add(r);
            }
            return rows;
        }

        private static string KeyOf(ParadoxTableFile t, object[] r) =>
            string.Join("|", Enumerable.Range(0, Math.Max(1, (int)t.primaryKeyFields)).Select(i => Convert.ToString(r[i])));

        private static Dictionary<string, object> ToDict(string[] names, object[] row)
        {
            var d = new Dictionary<string, object>();
            for (int i = 0; i < names.Length; i++) d[names[i]] = row[i];
            return d;
        }

        /// <summary>
        /// Checks the live table after a batch: record count == original + appended; the last
        /// <paramref name="appended"/> records plus a sample of existing ones are all found through the
        /// primary index and every secondary index (lookup on the index's first field).
        /// </summary>
        private static string Verify(string dataFolder, string table, string original, int appended, string label, StringBuilder log)
        {
            try
            {
                int originalCount;
                using (var o = ParadoxTableFile.OpenReadOnly(Path.Combine(original, table + ".db")))
                    originalCount = o.Enumerate().Count();

                using (var t = ParadoxTableFile.OpenReadOnly(Path.Combine(dataFolder, table + ".db")))
                {
                    var all = t.Enumerate().Select(r => r.DataValues.ToArray()).ToList();
                    if (all.Count != originalCount + appended)
                        return Fail(log, label, appended, $"record count {all.Count} != {originalCount}+{appended}");

                    var check = all.Skip(Math.Max(0, all.Count - appended)).ToList();
                    int step = Math.Max(1, (all.Count - appended) / VerifySampleExisting);
                    for (int i = 0; i < all.Count - appended; i += step) check.Add(all[i]);

                    int pkFields = Math.Max(1, (int)t.primaryKeyFields);
                    Func<object[], object[], bool> samePk = (a, b) =>
                        Enumerable.Range(0, pkFields).All(i => Equals(Convert.ToString(a[i]), Convert.ToString(b[i])));

                    if (t.PrimaryKeyIndex != null)
                    {
                        int missing = 0;
                        foreach (var r in check)
                        {
                            if (r[0] == null) continue;
                            var hits = t.PrimaryKeyIndex.Enumerate(new ParadoxCondition.Compare(ParadoxCompareOperator.Equal, r[0], 0, 0));
                            if (!hits.Any(x => samePk(x.DataValues, r))) missing++;
                        }
                        if (missing > 0) return Fail(log, label, appended, $"PX lookup missed {missing}/{check.Count}");
                    }

                    foreach (var ix in t.SecondaryIndexes)
                    {
                        int f0 = ix.FieldIndices[0], missing = 0, tested = 0;
                        foreach (var r in check)
                        {
                            if (r[f0] == null) continue;
                            tested++;
                            var hits = ix.Enumerate(new ParadoxCondition.Compare(ParadoxCompareOperator.Equal, r[f0], f0, 0));
                            if (!hits.Any(x => samePk(x.DataValues, r))) missing++;
                        }
                        if (missing > 0) return Fail(log, label, appended, $"secondary index on field {f0} missed {missing}/{tested}");
                    }
                    log.AppendLine($"[{label}] after {appended}: OK ({all.Count} records, checked {check.Count}, {t.SecondaryIndexes.Count()} secondary)");
                    return "OK";
                }
            }
            catch (Exception ex)
            {
                return Fail(log, label, appended, "EXC " + ex.Message);
            }
        }

        /// <summary>
        /// Diagnostic: for the table in <paramref name="folder"/>, looks up EVERY record through the PX and
        /// every secondary index and prints the misses (field values, type). Run it on a legacy, reader and
        /// Pdxrbld-rebuilt snapshot to tell write problems apart from lookup problems.
        /// </summary>
        public static int Diagnose(string folder, string table)
        {
            using (var t = ParadoxTableFile.OpenReadOnly(Path.Combine(folder, table + ".db")))
            {
                var all = t.Enumerate().Select(r => r.DataValues.ToArray()).ToList();
                int pkFields = Math.Max(1, (int)t.primaryKeyFields);
                Func<object[], object[], bool> samePk = (a, b) =>
                    Enumerable.Range(0, pkFields).All(i => Equals(Convert.ToString(a[i]), Convert.ToString(b[i])));
                Console.WriteLine($"[soakdiag] {folder}\\{table}: {all.Count} records, pkFields={pkFields}");
                int total = 0;
                if (t.PrimaryKeyIndex != null)
                {
                    int miss = 0;
                    foreach (var r in all)
                        if (r[0] != null && !t.PrimaryKeyIndex.Enumerate(new ParadoxCondition.Compare(ParadoxCompareOperator.Equal, r[0], 0, 0)).Any(x => samePk(x.DataValues, r)))
                        {
                            if (miss++ < 5) Console.WriteLine($"  PX miss: key={AllTableWriteComparisonTest.Fmt(r[0])}");
                        }
                    Console.WriteLine($"  PX: {miss}/{all.Count} missed");
                    total += miss;
                }
                foreach (var ix in t.SecondaryIndexes)
                {
                    int f0 = ix.FieldIndices[0], miss = 0, tested = 0, scanHits = 0;
                    foreach (var r in all)
                    {
                        if (r[f0] == null) continue;
                        tested++;
                        var cond = new ParadoxCondition.Compare(ParadoxCompareOperator.Equal, r[f0], f0, 0);
                        if (ix.Enumerate(cond).Any(x => samePk(x.DataValues, r))) continue;
                        miss++;
                        int dupes = all.Count(o => Equals(Convert.ToString(o[f0]), Convert.ToString(r[f0])));
                        try { if (ix.Enumerate(new ParadoxCondition.Compare(ParadoxCompareOperator.GreaterOrEqual, r[f0], f0, 0)).Any(x => samePk(x.DataValues, r))) scanHits++; } catch { }
                        if (miss <= 5)
                            Console.WriteLine($"  field {f0} ({t.FieldNames[f0]}) miss: value={AllTableWriteComparisonTest.Fmt(r[f0])} pk={AllTableWriteComparisonTest.Fmt(r[0])} rowsWithSameValue={dupes}");
                    }
                    if (miss > 0)
                        Console.WriteLine($"  secondary field {f0} ({t.FieldNames[f0]}, {ix.FieldIndices.Length} fields): {miss}/{tested} missed; {scanHits} of those present in full index scan");
                    total += miss;
                }
                Console.WriteLine($"  total misses: {total}");
                return total == 0 ? 0 : 2;
            }
        }

        /// <summary>Logical comparison of two snapshots: same records (in physical order and as sorted sets) and same header counters.</summary>
        public static int CompareLogical(string folderA, string folderB, string table)
        {
            List<string> Load(string folder, out string hdr)
            {
                using (var t = ParadoxTableFile.OpenReadOnly(Path.Combine(folder, table + ".db")))
                {
                    hdr = $"records={t.RecordCount}";
                    return t.Enumerate().Select(r => string.Join("|", r.DataValues.Select(v => v is byte[] bytes ? Convert.ToBase64String(bytes) : Convert.ToString(v, System.Globalization.CultureInfo.InvariantCulture)))).ToList();
                }
            }
            var a = Load(folderA, out var ha); var b = Load(folderB, out var hb);
            int orderDiffs = Enumerable.Range(0, Math.Min(a.Count, b.Count)).Count(i => a[i] != b[i]);
            var onlyA = a.Except(b).ToList(); var onlyB = b.Except(a).ToList();
            Console.WriteLine($"[soakcompare] {table}: A {ha} | B {hb} | physical-order diffs={orderDiffs} onlyA={onlyA.Count} onlyB={onlyB.Count}");
            foreach (var x in onlyA.Take(3)) Console.WriteLine("  onlyA: " + x);
            foreach (var x in onlyB.Take(3)) Console.WriteLine("  onlyB: " + x);
            return ha == hb && a.Count == b.Count && orderDiffs == 0 ? 0 : 2;
        }

        private static string Fail(StringBuilder log, string label, int appended, string msg)
        {
            log.AppendLine($"[{label}] after {appended}: FAIL {msg}");
            Console.WriteLine($"  [{label}] verify after {appended} rows: {msg}");
            return "FAIL " + msg;
        }
    }
}
