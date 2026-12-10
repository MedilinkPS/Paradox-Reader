using System;
using System.Data;
using System.IO;
using System.Linq;
using System.Windows.Forms;
using ParadoxReader.Sql;

namespace ParadoxDesktop
{
    /// <summary>
    /// Floating MDI child window providing a simple SQL script editor and
    /// runner ("SQL" - Run SQL, F8) against Paradox tables via the
    /// <see cref="ParadoxReader.Sql"/> ADO.NET-style wrapper
    /// (<see cref="ParadoxConnection"/>/<see cref="ParadoxCommand"/>).
    /// Multiple statements (separated by blank lines or ';') are executed in
    /// sequence; the last SELECT's results are shown in the grid, and a
    /// summary/errors are reported in the status bar.
    /// </summary>
    public partial class SqlEditorForm : Form
    {
        private ParadoxConnection connection;

        public string FilePath { get; private set; }

        public SqlEditorForm()
        {
            InitializeComponent();
        }

        /// <summary>
        /// Loads a .sql script file's contents into the editor, setting
        /// <see cref="FilePath"/> and the window title accordingly.
        /// </summary>
        public void LoadFromFile(string sqlFilePath)
        {
            sqlTextBox.Text = File.ReadAllText(sqlFilePath);
            FilePath = sqlFilePath;
            Text = Path.GetFileNameWithoutExtension(sqlFilePath);
        }

        /// <summary>
        /// Saves the current editor contents to a new .sql file chosen via a
        /// Save dialog, updating <see cref="FilePath"/> and the window title
        /// to the new location on success.
        /// </summary>
        public void SaveAs()
        {
            using (var dlg = new SaveFileDialog())
            {
                dlg.Filter = "SQL scripts (*.sql)|*.sql|All files (*.*)|*.*";
                dlg.DefaultExt = "sql";
                if (!string.IsNullOrEmpty(FilePath))
                {
                    dlg.FileName = Path.GetFileName(FilePath);
                    dlg.InitialDirectory = Path.GetDirectoryName(FilePath);
                }
                else
                {
                    dlg.FileName = "Untitled.sql";
                }

                if (dlg.ShowDialog(this) != DialogResult.OK) return;

                try
                {
                    File.WriteAllText(dlg.FileName, sqlTextBox.Text);
                    FilePath = dlg.FileName;
                    Text = Path.GetFileNameWithoutExtension(dlg.FileName);

                    MessageBox.Show(this, "SQL script saved as:\r\n" + dlg.FileName, "Save As",
                        MessageBoxButtons.OK, MessageBoxIcon.Information);
                }
                catch (Exception ex)
                {
                    MessageBox.Show(this, "Save As failed:\r\n" + ex.Message, "Save As",
                        MessageBoxButtons.OK, MessageBoxIcon.Error);
                }
            }
        }

        /// <summary>
        /// Runs the SQL script currently in the editor (Run SQL, F8). Bare
        /// table names are resolved relative to <paramref name="baseDirectory"/>
        /// if provided (typically the directory of the currently/most-recently
        /// open table), else the current working directory.
        /// </summary>
        public void RunSql(string baseDirectory)
        {
            string script = sqlTextBox.Text;
            if (string.IsNullOrEmpty(script) || script.Trim().Length == 0)
            {
                statusLabel.Text = "Nothing to run.";
                return;
            }

            var statements = SplitStatements(script);
            if (statements.Count == 0)
            {
                statusLabel.Text = "Nothing to run.";
                return;
            }

            resultsGridView.DataSource = null;

            if (connection == null)
                connection = new ParadoxConnection();
            string newBase = baseDirectory ?? Directory.GetCurrentDirectory();
            if (connection.State == ConnectionState.Open &&
                !string.Equals(connection.ConnectionString, newBase, StringComparison.OrdinalIgnoreCase))
                connection.Close();
            connection.ConnectionString = newBase;

            try
            {
                if (connection.State != ConnectionState.Open)
                    connection.Open();

                bool cancelled;
                Exception error;
                var outcome = BusyProgressForm.Run(this, "Running SQL", "Running query...",
                    (progress, cancellationToken) => ExecuteStatements(statements, progress, cancellationToken),
                    out cancelled, out error);

                if (cancelled)
                {
                    statusLabel.Text = "Run cancelled.";
                    return;
                }
                if (error != null) throw error;

                int totalAffected = outcome.Item1;
                DataTable lastResultTable = outcome.Item2;

                if (lastResultTable != null)
                {
                    var oldHeaderMode = resultsGridView.RowHeadersWidthSizeMode;
                    var oldColumnsMode = resultsGridView.AutoSizeColumnsMode;
                    var oldRowsMode = resultsGridView.AutoSizeRowsMode;
                    resultsGridView.RowHeadersWidthSizeMode = DataGridViewRowHeadersWidthSizeMode.EnableResizing;
                    resultsGridView.AutoSizeColumnsMode = DataGridViewAutoSizeColumnsMode.None;
                    resultsGridView.AutoSizeRowsMode = DataGridViewAutoSizeRowsMode.None;
                    resultsGridView.SuspendLayout();
                    try
                    {
                        resultsGridView.DataSource = lastResultTable;
                    }
                    finally
                    {
                        resultsGridView.ResumeLayout();
                        resultsGridView.AutoSizeRowsMode = oldRowsMode;
                        resultsGridView.AutoSizeColumnsMode = oldColumnsMode;
                        resultsGridView.RowHeadersWidthSizeMode = oldHeaderMode;
                    }
                    statusLabel.Text = string.Format("{0} statement(s) executed. Last SELECT returned {1} row(s).",
                        statements.Count, lastResultTable.Rows.Count);
                }
                else
                {
                    statusLabel.Text = string.Format("{0} statement(s) executed. {1} row(s) affected.",
                        statements.Count, totalAffected);
                }
            }
            catch (Exception ex)
            {
                MessageBox.Show(this, "SQL run failed:\r\n" + ex.Message, "Run SQL",
                    MessageBoxButtons.OK, MessageBoxIcon.Error);
                statusLabel.Text = "Run failed: " + ex.Message;
            }
        }

        /// <summary>
        /// Executes the statements on a background thread (called via <see cref="BusyProgressForm"/>).
        /// Progress is indeterminate; cancellation is checked between statements and while
        /// reading SELECT results. Returns (rows affected, last SELECT's results).
        /// </summary>
        private Tuple<int, DataTable> ExecuteStatements(System.Collections.Generic.List<string> statements,
            BusyProgress progress, System.Threading.CancellationToken cancellationToken)
        {
            int totalAffected = 0;
            DataTable lastResultTable = null;

            for (int i = 0; i < statements.Count; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                string statement = statements[i];
                string prefix = statements.Count > 1 ? string.Format("Statement {0} of {1}: ", i + 1, statements.Count) : "";
                progress.Report(-1, prefix + "running...");

                using (var cmd = (ParadoxCommand)connection.CreateCommand())
                {
                    cmd.CommandText = statement;

                    if (IsSelect(statement))
                    {
                        using (var reader = cmd.ExecuteReader())
                        {
                            var result = new DataTable();
                            for (int c = 0; c < reader.FieldCount; c++)
                            {
                                string name = reader.GetName(c);
                                string unique = name;
                                for (int n = 1; result.Columns.Contains(unique); n++) unique = name + "_" + n;
                                result.Columns.Add(unique, reader.GetFieldType(c) ?? typeof(object));
                            }

                            var values = new object[reader.FieldCount];
                            int rows = 0;
                            result.BeginLoadData();
                            while (reader.Read())
                            {
                                reader.GetValues(values);
                                result.Rows.Add(values);
                                if ((++rows & 0xFF) == 0)
                                {
                                    cancellationToken.ThrowIfCancellationRequested();
                                    progress.Report(-1, prefix + string.Format("{0:N0} row(s) read...", rows));
                                }
                            }
                            result.EndLoadData();
                            lastResultTable = result;
                        }
                    }
                    else
                    {
                        totalAffected += cmd.ExecuteNonQuery();
                    }
                }
            }

            return Tuple.Create(totalAffected, lastResultTable);
        }

        /// <summary>Splits a SQL script into individual statements on ';' terminators, ignoring blank entries.</summary>
        private static System.Collections.Generic.List<string> SplitStatements(string script)
        {
            return script.Split(';')
                .Select(s => s.Trim())
                .Where(s => s.Length > 0)
                .ToList();
        }

        private static bool IsSelect(string statement) =>
            statement.TrimStart().StartsWith("select", StringComparison.OrdinalIgnoreCase);

        // ----------------------------------------------------------------
        // Edit menu (Cut/Copy/Paste/Select All)
        // ----------------------------------------------------------------

        public void Cut() => sqlTextBox.Cut();

        public void Copy() => sqlTextBox.Copy();

        public void Paste() => sqlTextBox.Paste();

        public void SelectAll() => sqlTextBox.SelectAll();

        // ----------------------------------------------------------------
        // Export CSV
        // ----------------------------------------------------------------

        /// <summary>
        /// Exports the last SELECT's result set (currently shown in
        /// <see cref="resultsGridView"/>) to a CSV file chosen via a Save
        /// dialog. Shows an informational message if no results are available.
        /// </summary>
        public void ExportCsv()
        {
            var table = resultsGridView.DataSource as DataTable;
            if (table == null || table.Columns.Count == 0)
            {
                MessageBox.Show(this, "No SQL results to export. Run a SELECT statement first.", "Export",
                    MessageBoxButtons.OK, MessageBoxIcon.Information);
                return;
            }

            using (var dlg = new SaveFileDialog())
            {
                dlg.Filter = "CSV files (*.csv)|*.csv|All files (*.*)|*.*";
                dlg.DefaultExt = "csv";
                dlg.FileName = (string.IsNullOrEmpty(FilePath) ? "SqlResults" : Path.GetFileNameWithoutExtension(FilePath)) + ".csv";

                if (dlg.ShowDialog(this) != DialogResult.OK) return;

                try
                {
                    using (var writer = new StreamWriter(dlg.FileName, false, System.Text.Encoding.UTF8))
                    {
                        var columnNames = table.Columns.Cast<DataColumn>().Select(c => CsvEscape(c.ColumnName)).ToArray();
                        writer.WriteLine(string.Join(",", columnNames));

                        foreach (DataRow row in table.Rows)
                        {
                            var fields = new string[table.Columns.Count];
                            for (int i = 0; i < fields.Length; i++)
                            {
                                var value = row[i];
                                fields[i] = CsvEscape(value == null || value == DBNull.Value ? string.Empty : Convert.ToString(value));
                            }
                            writer.WriteLine(string.Join(",", fields));
                        }
                    }

                    MessageBox.Show(this, "Exported to:\r\n" + dlg.FileName, "Export",
                        MessageBoxButtons.OK, MessageBoxIcon.Information);
                }
                catch (Exception ex)
                {
                    MessageBox.Show(this, "Export failed:\r\n" + ex.Message, "Export",
                        MessageBoxButtons.OK, MessageBoxIcon.Error);
                }
            }
        }

        private static string CsvEscape(string value)
        {
            if (value == null) return string.Empty;
            if (value.IndexOfAny(new[] { ',', '"', '\r', '\n' }) >= 0)
                return "\"" + value.Replace("\"", "\"\"") + "\"";
            return value;
        }
    }
}
