using System;
using System.Drawing;
using System.Threading;
using System.Threading.Tasks;
using System.Windows.Forms;

namespace ParadoxDesktop
{
    /// <summary>
    /// Thread-safe progress sink for <see cref="BusyProgressForm"/>. The background
    /// operation just overwrites the latest values; the dialog polls them on a timer,
    /// so frequent reports never flood the UI thread's message queue.
    /// </summary>
    internal sealed class BusyProgress
    {
        private volatile int percent = -1;
        private volatile string message;

        /// <summary>0-100 for determinate progress, or negative for "unknown" (marquee).</summary>
        public int Percent => percent;

        public string Message => message;

        public void Report(int percent, string message = null)
        {
            this.percent = percent;
            if (message != null) this.message = message;
        }
    }

    /// <summary>
    /// Small modal dialog that runs an operation on a background thread, showing a
    /// determinate progress bar (when the operation reports a percentage) or a marquee
    /// bar (when it doesn't), plus a Cancel button wired to a <see cref="CancellationToken"/>.
    /// The dialog stays invisible for a short delay so quick operations don't flash it.
    /// </summary>
    internal sealed class BusyProgressForm : Form
    {
        private const int ShowDelayMs = 300;

        private readonly Func<BusyProgress, CancellationToken, object> operation;
        private readonly BusyProgress progress = new BusyProgress();
        private readonly CancellationTokenSource cts = new CancellationTokenSource();
        private readonly Label messageLabel;
        private readonly ProgressBar progressBar;
        private readonly Button cancelButton;
        private readonly System.Windows.Forms.Timer pollTimer;
        private readonly DateTime startedUtc = DateTime.UtcNow;
        private bool completed;

        private object result;
        private Exception error;
        private bool wasCancelled;

        private BusyProgressForm(string title, string initialMessage, Func<BusyProgress, CancellationToken, object> operation)
        {
            this.operation = operation;

            Text = title;
            FormBorderStyle = FormBorderStyle.FixedDialog;
            StartPosition = FormStartPosition.CenterParent;
            MinimizeBox = false;
            MaximizeBox = false;
            ShowInTaskbar = false;
            ClientSize = new Size(420, 110);
            Opacity = 0;

            messageLabel = new Label
            {
                AutoEllipsis = true,
                Location = new Point(12, 12),
                Size = new Size(396, 20),
                Text = initialMessage ?? "Working...",
            };
            progressBar = new ProgressBar
            {
                Location = new Point(12, 38),
                Size = new Size(396, 22),
                Style = ProgressBarStyle.Marquee,
                MarqueeAnimationSpeed = 30,
            };
            cancelButton = new Button
            {
                Text = "Cancel",
                Location = new Point(333, 72),
                Size = new Size(75, 26),
            };
            cancelButton.Click += (s, e) => RequestCancel();
            CancelButton = cancelButton;

            Controls.Add(messageLabel);
            Controls.Add(progressBar);
            Controls.Add(cancelButton);

            pollTimer = new System.Windows.Forms.Timer { Interval = 100 };
            pollTimer.Tick += (s, e) => UpdateFromProgress();
        }

        /// <summary>
        /// Runs <paramref name="operation"/> on a background thread while showing this dialog
        /// modally. Returns the operation's result, or default if it was cancelled or failed.
        /// </summary>
        public static T Run<T>(IWin32Window owner, string title, string initialMessage,
            Func<BusyProgress, CancellationToken, T> operation, out bool cancelled, out Exception error)
        {
            using (var form = new BusyProgressForm(title, initialMessage, (p, t) => operation(p, t)))
            {
                form.ShowDialog(owner);
                cancelled = form.wasCancelled;
                error = form.error;
                return form.result is T value ? value : default(T);
            }
        }

        protected override void OnShown(EventArgs e)
        {
            base.OnShown(e);
            pollTimer.Start();

            var token = cts.Token;
            Task.Run(() =>
            {
                object r = null; Exception ex = null; bool cancelled = false;
                try
                {
                    r = operation(progress, token);
                    cancelled = token.IsCancellationRequested;
                }
                catch (OperationCanceledException) { cancelled = true; }
                catch (Exception e2) { ex = e2; }

                try { BeginInvoke((Action)(() => OnCompleted(r, ex, cancelled))); }
                catch (InvalidOperationException) { }
            });
        }

        private void UpdateFromProgress()
        {
            if (completed) return;

            if (Opacity < 1 && (DateTime.UtcNow - startedUtc).TotalMilliseconds >= ShowDelayMs)
                Opacity = 1;

            int pct = progress.Percent;
            if (pct < 0)
            {
                if (progressBar.Style != ProgressBarStyle.Marquee) progressBar.Style = ProgressBarStyle.Marquee;
            }
            else
            {
                if (progressBar.Style != ProgressBarStyle.Continuous) progressBar.Style = ProgressBarStyle.Continuous;
                progressBar.Value = Math.Max(0, Math.Min(100, pct));
            }

            string msg = progress.Message;
            if (!cts.IsCancellationRequested && msg != null && msg != messageLabel.Text)
                messageLabel.Text = msg;
        }

        private void OnCompleted(object r, Exception ex, bool cancelled)
        {
            completed = true;
            pollTimer.Stop();
            result = r;
            error = ex;
            wasCancelled = cancelled;
            Close();
        }

        private void RequestCancel()
        {
            if (completed || cts.IsCancellationRequested) return;
            cts.Cancel();
            cancelButton.Enabled = false;
            cancelButton.Text = "Cancelling...";
            messageLabel.Text = "Cancelling, please wait...";
        }

        protected override void OnFormClosing(FormClosingEventArgs e)
        {
            if (!completed)
            {
                // Keep the dialog open until the background work has actually stopped.
                e.Cancel = true;
                RequestCancel();
            }
            base.OnFormClosing(e);
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                pollTimer.Dispose();
                cts.Dispose();
            }
            base.Dispose(disposing);
        }
    }
}
