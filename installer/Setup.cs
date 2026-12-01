using System;
using System.Diagnostics;
using System.Drawing;
using System.IO;
using System.IO.Compression;
using System.Reflection;
using System.Threading.Tasks;
using System.Windows.Forms;

namespace OcnSetup
{
    static class Program
    {
        static readonly string LogPath = Path.Combine(Path.GetTempPath(), "ocn-setup.log");

        static void Log(string message)
        {
            try { File.AppendAllText(LogPath, DateTime.Now.ToString("HH:mm:ss") + " " + message + Environment.NewLine); }
            catch { }
        }

        [STAThread]
        static int Main(string[] args)
        {
            try { File.Delete(LogPath); } catch { }
            Log("start args=" + string.Join(" ", args));
            Log("resources=" + string.Join(",", Assembly.GetExecutingAssembly().GetManifestResourceNames()));
            bool silent = Array.Exists(args, argument =>
                argument.Equals("/S", StringComparison.OrdinalIgnoreCase) ||
                argument.Equals("--silent", StringComparison.OrdinalIgnoreCase));

            string temp = Path.Combine(Path.GetTempPath(), "ocn-setup-" + Guid.NewGuid().ToString("N"));
            try
            {
                Directory.CreateDirectory(temp);
                string zip = Path.Combine(temp, "payload.zip");
                using (var stream = Assembly.GetExecutingAssembly().GetManifestResourceStream("OCN.payload.zip"))
                using (var file = File.Create(zip))
                {
                    if (stream == null)
                    {
                        throw new InvalidOperationException("embedded payload is missing");
                    }
                    stream.CopyTo(file);
                }

                ZipFile.ExtractToDirectory(zip, temp);
                string script = Path.Combine(temp, "install.ps1");
                if (!File.Exists(script))
                {
                    throw new FileNotFoundException("install.ps1 is missing from the payload");
                }

                if (silent)
                {
                    return Installer.Run(script, null);
                }

                Application.EnableVisualStyles();
                Application.SetCompatibleTextRenderingDefault(false);
                using (var form = new SetupForm(script))
                {
                    Application.Run(form);
                    return form.ExitCode;
                }
            }
            catch (Exception error)
            {
                Log("error: " + error);
                if (silent)
                {
                    return 1;
                }
                MessageBox.Show(error.Message, "OCN Setup", MessageBoxButtons.OK, MessageBoxIcon.Error);
                return 1;
            }
            finally
            {
                try { Directory.Delete(temp, true); } catch { }
            }
        }
    }

    static class Installer
    {
        public static int Run(string script, Action<string> log)
        {
            string installDir = Path.Combine(
                Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData),
                "OCN", "bin");
            var info = new ProcessStartInfo(
                "powershell",
                "-NoProfile -ExecutionPolicy Bypass -File \"" + script +
                "\" -InstallDir \"" + installDir + "\" -AddToPath yes")
            {
                UseShellExecute = false,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                CreateNoWindow = true
            };

            using (var process = Process.Start(info))
            {
                process.OutputDataReceived += (_, eventArgs) =>
                {
                    if (eventArgs.Data != null && log != null) log(eventArgs.Data);
                };
                process.ErrorDataReceived += (_, eventArgs) =>
                {
                    if (eventArgs.Data != null && log != null) log(eventArgs.Data);
                };
                process.BeginOutputReadLine();
                process.BeginErrorReadLine();
                process.WaitForExit();
                return process.ExitCode;
            }
        }
    }

    class SetupForm : Form
    {
        private readonly string script;
        private readonly Label status;
        private readonly ProgressBar progress;
        private readonly Button installButton;
        private bool installed;
        public int ExitCode { get; private set; }

        public SetupForm(string script)
        {
            this.script = script;
            Text = "OCN Setup";
            ClientSize = new Size(560, 300);
            BackColor = Color.FromArgb(11, 16, 32);
            ForeColor = Color.FromArgb(230, 233, 242);
            FormBorderStyle = FormBorderStyle.FixedDialog;
            MaximizeBox = false;
            StartPosition = FormStartPosition.CenterScreen;

            var title = new Label
            {
                Text = "OpenCompute Network",
                Font = new Font("Segoe UI", 18f, FontStyle.Bold),
                ForeColor = ForeColor,
                AutoSize = true,
                Location = new Point(28, 24)
            };
            var subtitle = new Label
            {
                Text = "Install the compute CLI for this user",
                Font = new Font("Segoe UI", 9f),
                ForeColor = Color.FromArgb(143, 151, 173),
                AutoSize = true,
                Location = new Point(30, 66)
            };
            status = new Label
            {
                Text = "Ready to install.",
                Font = new Font("Segoe UI", 9f),
                ForeColor = Color.FromArgb(143, 151, 173),
                AutoSize = false,
                Size = new Size(500, 64),
                Location = new Point(30, 104)
            };
            progress = new ProgressBar
            {
                Style = ProgressBarStyle.Marquee,
                MarqueeAnimationSpeed = 0,
                Location = new Point(30, 176),
                Size = new Size(500, 6)
            };
            installButton = new Button
            {
                Text = "Install",
                Location = new Point(350, 210),
                Size = new Size(180, 40),
                FlatStyle = FlatStyle.Flat,
                BackColor = Color.FromArgb(91, 140, 255),
                ForeColor = Color.White,
                Font = new Font("Segoe UI", 10f, FontStyle.Bold)
            };
            installButton.FlatAppearance.BorderSize = 0;
            installButton.Click += async (_, __) =>
            {
                if (installed)
                {
                    Close();
                    return;
                }
                await InstallAsync();
            };

            Controls.Add(title);
            Controls.Add(subtitle);
            Controls.Add(status);
            Controls.Add(progress);
            Controls.Add(installButton);
        }

        private async Task InstallAsync()
        {
            installButton.Enabled = false;
            progress.MarqueeAnimationSpeed = 40;
            status.Text = "Installing…";

            int code = await Task.Run(() => Installer.Run(script, line =>
            {
                try
                {
                    BeginInvoke((Action)(() => status.Text = line));
                }
                catch
                {
                }
            }));

            progress.MarqueeAnimationSpeed = 0;
            ExitCode = code;
            installButton.Enabled = true;
            installButton.Text = "Close";
            if (code == 0)
            {
                installed = true;
                status.Text = "Installed to %LOCALAPPDATA%\\OCN\\bin. Open a new terminal and run: ocn-compute probe";
            }
            else
            {
                status.Text = "Installation failed (exit " + code + ").";
            }
        }
    }
}
